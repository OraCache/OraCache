package sharding

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The new shard receives floor(B/N) buckets. Give the extra slots to the
// largest old shards first so existing owners never have to exchange buckets.
func plan(current []string, added string) ([]string, error) {
	sizes := make(map[string]int)
	for _, id := range current {
		sizes[id]++
	}
	n := len(sizes) + 1
	if sizes[added] > 0 {
		return nil, status.Error(codes.AlreadyExists, "shard already allocated")
	}
	if n > len(current) {
		return nil, status.Error(codes.ResourceExhausted, "no free bucket")
	}
	ids := slices.SortedFunc(maps.Keys(sizes), func(a, b string) int {
		return cmp.Or(cmp.Compare(sizes[b], sizes[a]), cmp.Compare(a, b))
	})
	for i, id := range ids {
		sizes[id] -= len(current) / n
		if i < len(current)%n {
			sizes[id]--
		}
	}
	target := slices.Clone(current)
	for i, id := range current {
		if sizes[id] > 0 {
			target[i] = added
			sizes[id]--
		}
	}
	return target, nil
}

func (c *Cluster) AddShard(_ context.Context, req *spb.AddShardRequest) (*spb.Operation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "cluster stopped")
	}
	top := c.topology.Load()
	id := req.GetShardId()
	if slices.Contains(top.Target, id) {
		return nil, status.Error(codes.AlreadyExists, "shard already allocated")
	}
	if c.active != nil {
		return nil, status.Error(codes.FailedPrecondition, "another plan is active")
	}
	if id == "" || c.cfg.Groups[id] == nil || !maps.Equal(c.cfg.Groups[id], req.RaftGroupIdsByRegion) {
		return nil, status.Error(codes.InvalidArgument, "expected prepared groups for every region")
	}
	target, err := plan(top.Target, id)
	if err != nil {
		return nil, err
	}
	var moves []uint32
	for i, owner := range target {
		if owner != top.Target[i] {
			moves = append(moves, uint32(i))
		}
	}
	op := &spb.Operation{Id: fmt.Sprintf("op-%d", len(c.operations)+1), ShardId: id, Status: "RUNNING", Regions: make(map[string]*spb.RegionProgress)}
	for _, region := range c.regions {
		op.Regions[region] = &spb.RegionProgress{Phase: "PLANNED", Total: uint32(len(moves))}
	}
	next := proto.Clone(top).(*spb.Topology)
	next.Target, next.Revision = target, top.Revision+1
	c.operations[op.Id], c.active = op, op
	c.topology.Store(next)
	for _, region := range c.regions {
		c.wg.Go(func() { c.runRegion(op, region, moves) })
	}
	return proto.Clone(op).(*spb.Operation), nil
}

func (c *Cluster) GetConfig(context.Context, *spb.GetConfigRequest) (*spb.Topology, error) {
	return proto.Clone(c.topology.Load()).(*spb.Topology), nil
}

func (c *Cluster) GetOperation(_ context.Context, req *spb.GetOperationRequest) (*spb.Operation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	op := c.operations[req.GetOperationId()]
	if op == nil {
		return nil, status.Error(codes.NotFound, "unknown operation")
	}
	return proto.Clone(op).(*spb.Operation), nil
}

type attempt struct {
	region   string
	transfer *spb.Transfer
	deadline time.Time
	decision string
	serving  chan struct{}
}

func (c *Cluster) begin(region string, id uint32) *attempt {
	c.mu.Lock()
	defer c.mu.Unlock()
	top := c.topology.Load()
	src := top.Current[region].Buckets[id]
	shard := top.Target[id]
	c.nextID++
	a := &attempt{region: region, serving: make(chan struct{}), transfer: &spb.Transfer{
		Id: c.nextID, Bucket: id, From: src,
		To: &spb.Route{ShardId: shard, GroupId: c.cfg.Groups[shard][region], Epoch: src.Epoch + 1},
	}}
	c.attempts[region] = a
	p := c.active.Regions[region]
	p.Bucket, p.Phase, p.Reason = id, "COPYING", ""
	return a
}

func (c *Cluster) phase(a *attempt, phase string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.active.Regions[a.region]
	p.Phase, p.Reason = phase, ""
	if phase == "SWITCHING" {
		a.deadline = time.Now().Add(c.cfg.CutoverTimeout)
	}
}

// A single critical section decides the outcome and publishes the route.
// A concurrent commit in another region is preserved by cloning the latest map.
func (c *Cluster) decide(a *attempt, ready bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if a.decision != "" {
		return a.decision == "COMMIT"
	}
	top, t := c.topology.Load(), a.transfer
	if ready && c.attempts[a.region] == a && top.Target[t.Bucket] == t.To.ShardId &&
		proto.Equal(top.Current[a.region].Buckets[t.Bucket], t.From) {
		next := proto.Clone(top).(*spb.Topology)
		next.Current[a.region].Buckets[t.Bucket] = t.To
		next.Revision++
		if time.Now().Before(a.deadline) {
			a.decision = "COMMIT"
			c.topology.Store(next)
			return true
		}
	}
	a.decision = "ABORT"
	return false
}

func (c *Cluster) runRegion(op *spb.Operation, region string, moves []uint32) {
	for _, id := range moves {
		for {
			a := c.begin(region, id)
			err := c.move(a)
			c.mu.Lock()
			p := op.Regions[region]
			if err != nil {
				p.Reason = err.Error()
				// Fail closed. Keep this plan reserved and expose the last step.
				op.Status = "BLOCKED"
				c.mu.Unlock()
				return
			}
			if a.decision == "COMMIT" {
				p.Reason = ""
				p.Completed++
				c.mu.Unlock()
				break
			}
			p.Phase, p.Reason = "ABORTED", "retrying transfer after timeout, temporary failure or transfer budget exhaustion"
			p.Retries++
			c.mu.Unlock()
			if !wait(c.ctx, 100*time.Millisecond) {
				return
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	op.Regions[region].Phase = "DONE"
	for _, progress := range op.Regions {
		if progress.Phase != "DONE" {
			return
		}
	}
	op.Status, c.active = "DONE", nil
}
