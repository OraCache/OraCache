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

// Fill the least loaded remaining shard, breaking ties by ID. With the
// balanced input produced by plan, only buckets of the departing shard move.
func planRemoval(current []string, removed string) ([]string, error) {
	sizes := make(map[string]int)
	for _, owner := range current {
		sizes[owner]++
	}
	if sizes[removed] == 0 {
		return nil, status.Error(codes.NotFound, "shard is not active")
	}
	delete(sizes, removed)
	if len(sizes) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "cannot remove the last shard")
	}
	ids := slices.Sorted(maps.Keys(sizes))
	target := slices.Clone(current)
	for i, owner := range current {
		if owner != removed {
			continue
		}
		to := ids[0]
		for _, id := range ids[1:] {
			if sizes[id] < sizes[to] {
				to = id
			}
		}
		target[i] = to
		sizes[to]++
	}
	return target, nil
}

func (c *Cluster) AddShard(ctx context.Context, req *spb.AddShardRequest) (*spb.Operation, error) {
	top := c.topology.Load()
	id := req.GetShardId()
	if slices.Contains(top.Target, id) || top.LastOperationByShard[id] != "" {
		return nil, status.Error(codes.AlreadyExists, "shard ID already used")
	}
	if err := c.checkIdle(top); err != nil {
		return nil, err
	}
	if id == "" || c.cfg.Groups[id] == nil || !maps.Equal(c.cfg.Groups[id], req.RaftGroupIdsByRegion) {
		return nil, status.Error(codes.InvalidArgument, "expected prepared groups for every region")
	}
	target, err := plan(top.Target, id)
	if err != nil {
		return nil, err
	}
	return c.validateAndStart(ctx, top, target, id, "ADD")
}

func (c *Cluster) RemoveShard(ctx context.Context, req *spb.RemoveShardRequest) (*spb.Operation, error) {
	id := req.GetShardId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "shard ID is required")
	}
	top := c.topology.Load()
	if err := c.checkIdle(top); err != nil {
		return nil, err
	}
	target, err := planRemoval(top.Target, id)
	if err != nil {
		return nil, err
	}
	return c.validateAndStart(ctx, top, target, id, "REMOVE")
}

// A secondary waits for the master's evictions and cannot evict independently.
// Check every source and destination, including the departing shard, before
// changing the map. Unused groups in the catalog need not be online.
func (c *Cluster) checkGroups(ctx context.Context, current []string, id string) error {
	if len(c.regions) > 2 {
		return status.Error(codes.FailedPrecondition, "storage replication supports at most one secondary region")
	}
	active := map[string]bool{id: true}
	for _, owner := range current {
		active[owner] = true
	}
	var baseline *spb.Group
	for _, shard := range slices.Sorted(maps.Keys(active)) {
		regions := c.cfg.Groups[shard]
		for _, region := range c.regions {
			gid := regions[region]
			info, err := c.groups[gid].Inspect(ctx)
			if err != nil {
				return err
			}
			if info.GetGroupId() != gid || info.ShardId != shard || info.Region != region || info.MasterRegion != c.cfg.Master {
				return status.Errorf(codes.FailedPrecondition, "unexpected identity or master for %s", gid)
			}
			if info.Store.GetMaxBytes() <= 0 || info.Store.GetMaxVersions() <= 0 || info.Store.GetMaxValueBytes() <= 0 {
				return status.Errorf(codes.FailedPrecondition, "missing or invalid Store limits for %s", gid)
			}
			if baseline == nil {
				baseline = info
			} else if !proto.Equal(baseline.Store, info.Store) {
				return status.Errorf(codes.FailedPrecondition, "incompatible Store limits: %s (%v), %s (%v)", baseline.GroupId, baseline.Store, gid, info.Store)
			}
			if region == c.cfg.Master {
				if len(regions) == 1 && info.TargetRegion == "" || len(regions) == 2 && info.TargetRegion != region && regions[info.TargetRegion] != "" {
					continue
				}
			} else if info.SourceGroupId == regions[c.cfg.Master] {
				continue
			}
			return status.Errorf(codes.FailedPrecondition, "inconsistent regional replication for %s", gid)
		}
	}
	return nil
}

func (c *Cluster) checkIdle(top *spb.Topology) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.canStart(top)
}

func (c *Cluster) canStart(top *spb.Topology) error {
	if c.ctx.Err() != nil {
		return status.Error(codes.Unavailable, "cluster stopped")
	}
	if c.active != nil || c.topology.Load() != top {
		return status.Error(codes.FailedPrecondition, "another plan is active or the map has changed")
	}
	return nil
}

// Inspect may involve network I/O. Recheck the immutable map under the lock
// so another plan cannot change the set of groups between validation and publish.
func (c *Cluster) validateAndStart(ctx context.Context, top *spb.Topology, target []string, id, action string) (*spb.Operation, error) {
	if err := c.checkGroups(ctx, top.Target, id); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.canStart(top); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	var moves []uint32
	for i, owner := range target {
		if owner != top.Target[i] {
			moves = append(moves, uint32(i))
		}
	}
	op := &spb.Operation{Id: fmt.Sprintf("op-%d", len(c.operations)+1), ShardId: id, Action: action, Status: "RUNNING", Regions: make(map[string]*spb.RegionProgress)}
	for _, region := range c.regions {
		op.Regions[region] = &spb.RegionProgress{Phase: "PLANNED", Total: uint32(len(moves))}
	}
	next := proto.Clone(top).(*spb.Topology)
	next.Target, next.Revision = target, top.Revision+1
	if next.LastOperationByShard == nil {
		next.LastOperationByShard = make(map[string]string)
	}
	next.LastOperationByShard[id] = op.Id
	c.operations[op.Id], c.active = op, op
	c.masterProgress = make(chan struct{})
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
	region      string
	transfer    *spb.Transfer
	deadline    time.Time
	decision    string
	retryReason string
}

func (c *Cluster) begin(region string, id uint32) *attempt {
	c.mu.Lock()
	defer c.mu.Unlock()
	top := c.topology.Load()
	src := top.Current[region].Buckets[id]
	shard := top.Target[id]
	c.nextID++
	a := &attempt{region: region, transfer: &spb.Transfer{
		Id: c.nextID, Bucket: id, From: src,
		To: &spb.Route{ShardId: shard, GroupId: c.cfg.Groups[shard][region], Epoch: src.Epoch + 1},
	}}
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

// Regions follow the same ordered list. A secondary can copy concurrently
// but must keep serving the old route until the master can publish evictions.
// Otherwise the secondary may fill the space required to ACK a pending Put
// while the master's full outbox prevents it from evicting that very key.
func (c *Cluster) waitForMaster(a *attempt) error {
	if a.region == c.cfg.Master {
		return nil
	}
	for {
		c.mu.Lock()
		p := c.active.Regions[a.region]
		if c.active.Regions[c.cfg.Master].Completed > p.Completed {
			c.mu.Unlock()
			return nil
		}
		progress := c.masterProgress
		if progress == nil {
			c.mu.Unlock()
			return status.Error(codes.FailedPrecondition, "master transfer blocked")
		}
		p.Phase = "WAITING_MASTER"
		c.mu.Unlock()
		select {
		case <-progress:
		case <-c.ctx.Done():
			return c.ctx.Err()
		}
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
	if ready && top.Target[t.Bucket] == t.To.ShardId &&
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
		delay := 100 * time.Millisecond
		for {
			a := c.begin(region, id)
			err := c.move(a)
			c.mu.Lock()
			p := op.Regions[region]
			if err != nil {
				p.Reason = err.Error()
				// Fail closed. Keep this plan reserved and expose the last step.
				op.Status = "BLOCKED"
				if region == c.cfg.Master {
					close(c.masterProgress)
					c.masterProgress = nil
				}
				c.mu.Unlock()
				return
			}
			if a.decision == "COMMIT" {
				p.Reason = ""
				p.Completed++
				if region == c.cfg.Master {
					close(c.masterProgress)
					c.masterProgress = make(chan struct{})
				}
				c.mu.Unlock()
				break
			}
			p.Phase, p.Reason = "ABORTED", a.retryReason
			if p.Reason == "" {
				p.Reason = "cutover deadline exceeded"
			}
			p.Retries++
			c.mu.Unlock()
			if !wait(c.ctx, delay) {
				return
			}
			delay = min(2*delay, time.Second)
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
