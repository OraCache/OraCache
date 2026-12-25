package sharding

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Persistence stores one snapshot per CP namespace. A nil payload at a
// positive revision is the bootstrap marker created with the catalog.
// SaveShards compares the previous revision and returns the winning bytes
// and revision in the same transaction, including on a failed comparison.
type Persistence interface {
	LoadShards(context.Context) ([]byte, int64, error)
	SaveShards(context.Context, int64, []byte) ([]byte, int64, error)
}

// PublishShard commits the extended catalog and its first plan in one CAS.
// A return at the original revision means a competing catalog update won.
type PublishShard func(context.Context, int64, []byte) ([]byte, int64, error)

// Only metadata lives here. Images and journals belong to the Raft groups.
// A transfer and its bucket owner must always be read and written together.
type snapshot struct {
	Version    int
	Writer     string
	Groups     map[string]map[string]string
	Topology   *spb.Topology
	Operations map[string]*spb.Operation
	Moves      []uint32
	Transfers  map[string]*spb.Transfer
	NextID     uint64
}

func (c *Cluster) encode(top *spb.Topology) ([]byte, error) {
	return json.Marshal(snapshot{
		Version: 1, Writer: c.writer, Groups: c.cfg.Groups, Topology: top,
		Operations: c.operations, Moves: c.moves, Transfers: c.transfers, NextID: c.nextID,
	})
}

func (c *Cluster) restore(top *spb.Topology) error {
	store := c.cfg.Persistence
	raw, rev, err := store.LoadShards(c.ctx)
	if err != nil {
		return fmt.Errorf("load sharding state: %w", err)
	}
	if rev == 0 {
		return fmt.Errorf("missing sharding state for existing catalog")
	}
	if raw != nil {
		var s snapshot
		if err := json.Unmarshal(raw, &s); err != nil {
			return fmt.Errorf("decode sharding state: %w", err)
		}
		if err := c.validateSnapshot(&s); err != nil {
			return err
		}
		top, c.operations, c.moves, c.transfers, c.nextID = s.Topology, s.Operations, s.Moves, s.Transfers, s.NextID
	}

	// Claim before issuing even a RESUME. A delayed commit from a previous
	// process must lose its CAS, even when the map itself hasn't changed.
	c.writer = rand.Text()
	data, err := c.encode(top)
	if err != nil {
		return err
	}
	if err := c.persist(c.ctx, rev, data, store.SaveShards); err != nil {
		return fmt.Errorf("claim sharding state: %w", err)
	}
	c.topology.Store(top)
	if c.active != nil {
		c.mu.Lock()
		c.startRegions()
		c.mu.Unlock()
	}
	return nil
}

func (c *Cluster) validateSnapshot(s *snapshot) error {
	top := s.Topology
	if s.Version != 1 || s.Writer == "" || top.GetRevision() == 0 || top.InitialShards != c.cfg.InitialShards ||
		top.MasterRegion != c.cfg.Master || len(top.Target) != int(count) || len(top.Current) != len(c.regions) ||
		!maps.EqualFunc(s.Groups, c.cfg.Groups, maps.Equal[map[string]string, map[string]string]) {
		return fmt.Errorf("incompatible sharding snapshot or group catalog")
	}
	if s.Operations == nil || s.Transfers == nil || len(s.Operations) > 2*len(s.Groups) {
		return fmt.Errorf("invalid sharding history")
	}
	for i := 1; i <= len(s.Operations); i++ {
		id := fmt.Sprintf("op-%d", i)
		op := s.Operations[id]
		if op.GetId() != id || s.Groups[op.ShardId] == nil || top.LastOperationByShard[op.ShardId] == "" {
			return fmt.Errorf("invalid sharding operation %s", id)
		}
		if op.Status != "DONE" {
			if c.active != nil || (op.Status != "RUNNING" && op.Status != "BLOCKED") || len(s.Moves) == 0 ||
				len(op.Regions) != len(c.regions) || i != len(s.Operations) {
				return fmt.Errorf("invalid active sharding operation %s", id)
			}
			c.active = op
		}
	}
	for shard, id := range top.LastOperationByShard {
		if s.Operations[id].GetShardId() != shard {
			return fmt.Errorf("unknown operation for shard %s", shard)
		}
	}
	if c.active == nil && (len(s.Moves) != 0 || len(s.Transfers) != 0) {
		return fmt.Errorf("sharding transfers without an active operation")
	}
	for i, id := range s.Moves {
		if id >= count || i > 0 && id <= s.Moves[i-1] {
			return fmt.Errorf("invalid bucket order")
		}
	}
	var changes uint64
	for _, region := range c.regions {
		routes := top.Current[region].GetBuckets()
		if len(routes) != int(count) {
			return fmt.Errorf("missing bucket routes for %s", region)
		}
		p := c.active.GetRegions()[region]
		if c.active != nil && (p == nil || p.Total != uint32(len(s.Moves)) || p.Completed > p.Total || (p.Phase == "DONE") != (p.Completed == p.Total)) {
			return fmt.Errorf("invalid sharding progress for %s", region)
		}
		for id, r := range routes {
			if r.GetEpoch() == 0 || r.GroupId == "" || s.Groups[r.ShardId][region] != r.GroupId || s.Groups[top.Target[id]][region] == "" {
				return fmt.Errorf("invalid route for %s bucket %d", region, id)
			}
			changes += r.Epoch - 1
			// Only the pending transfer may have switched ownership without
			// advancing Completed yet. Both routes are checked below.
			if t := s.Transfers[region]; t != nil && t.Bucket == uint32(id) {
				continue
			}
			needsMove := r.ShardId != top.Target[id]
			if needsMove != slices.Contains(s.Moves[p.GetCompleted():], uint32(id)) {
				return fmt.Errorf("move and owner disagree for %s bucket %d", region, id)
			}
		}
	}
	if top.Revision != 1+uint64(len(s.Operations))+changes || s.NextID < changes {
		return fmt.Errorf("inconsistent sharding revision or transfer sequence")
	}
	for region, t := range s.Transfers {
		p := c.active.Regions[region]
		if p == nil || p.Completed >= p.Total || t.GetId() == 0 || t.Id > s.NextID || t.Bucket != s.Moves[p.Completed] ||
			t.From.GetEpoch() == 0 || t.To.GetEpoch() == 0 || t.To.Epoch != t.From.Epoch+1 || t.From.ShardId == t.To.ShardId ||
			t.From.GroupId == "" || s.Groups[t.From.ShardId][region] != t.From.GroupId ||
			t.To.ShardId != top.Target[t.Bucket] || s.Groups[t.To.ShardId][region] != t.To.GroupId {
			return fmt.Errorf("invalid pending transfer for %s", region)
		}
		if r := top.Current[region].Buckets[t.Bucket]; !proto.Equal(r, t.From) && !proto.Equal(r, t.To) {
			return fmt.Errorf("transfer and owner disagree for %s", region)
		}
	}
	return nil
}

var lostWriter = status.Error(codes.Unavailable, "sharding coordinator superseded")

// An idle, superseded process must not keep handing out its old map.
func (c *Cluster) checkWriter(ctx context.Context) ([]byte, error) {
	if c.cfg.Persistence == nil {
		return nil, nil
	}
	if c.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "sharding coordinator stopped")
	}
	raw, rev, err := c.cfg.Persistence.LoadShards(ctx)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "sharding store unavailable")
	}
	if rev == c.revision.Load() {
		return raw, nil
	}
	// A concurrent local save can also change the revision during this read.
	var current struct{ Writer string }
	if json.Unmarshal(raw, &current) != nil || current.Writer != c.writer {
		c.stop(lostWriter)
		return nil, lostWriter
	}
	return raw, nil
}

func savedOperation(raw []byte, id string) (*spb.Operation, error) {
	var s struct{ Operations map[string]*spb.Operation }
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, status.Error(codes.Unavailable, "invalid sharding snapshot")
	}
	return operationByID(s.Operations, id)
}

func operationByID(ops map[string]*spb.Operation, id string) (*spb.Operation, error) {
	if ops[id] == nil {
		return nil, status.Error(codes.NotFound, "unknown operation")
	}
	return proto.Clone(ops[id]).(*spb.Operation), nil
}

// save runs under lockChange. Only the encoded snapshot must stay immutable
// while etcd is responding. Keep progress updates and aborts independent.
func (c *Cluster) save(ctx context.Context, top *spb.Topology) error {
	return c.savePlan(ctx, top, nil)
}

func (c *Cluster) savePlan(ctx context.Context, top *spb.Topology, publish PublishShard) error {
	if c.cfg.Persistence == nil {
		if publish != nil {
			_, _, err := publish(ctx, 0, nil)
			return err
		}
		return nil
	}
	if publish == nil {
		publish = c.cfg.Persistence.SaveShards
	}
	data, err := c.encode(top)
	if err != nil {
		return err
	}
	c.saving = true
	c.mu.Unlock()
	err = c.persist(ctx, c.revision.Load(), data, publish)
	c.mu.Lock()
	c.saving = false
	return err
}

// A read at prev cannot rule out a delayed write. Claims and updates retry
// the same CAS until a different revision proves which snapshot won. After
// a request deadline the previous snapshot competes at that same revision.
func (c *Cluster) persist(ctx context.Context, prev int64, data []byte, publish PublishShard) error {
	store := c.cfg.Persistence
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	uncertain := false
	var lastWarning time.Time
	for delay := 25 * time.Millisecond; c.ctx.Err() == nil; delay = min(delay*2, time.Second) {
		call, want := ctx, data
		if ctx.Err() != nil {
			call, want = c.ctx, c.saved
			// A deadline fallback must never append the proposed groups.
			publish = store.SaveShards
		}
		got, rev, err := publish(call, prev, want)
		if err != nil {
			// Only a definite refusal of the first attempt rules out a write.
			if !uncertain && rejected(err) {
				return err
			}
			uncertain = true
			if call.Err() != nil {
				continue // switch to the deadline fallback without waiting
			}
			// Reads can succeed even when every subsequent write fails.
			writeErr := err
			got, rev, err = store.LoadShards(call)
			if err != nil || rev == prev {
				if c.cfg.Logger != nil && time.Since(lastWarning) >= 30*time.Second {
					c.cfg.Logger.WarnContext(call, "sharding snapshot write unconfirmed, retrying",
						"registration", c.revision.Load() == 0, "revision", prev, "error", errors.Join(writeErr, err))
					lastWarning = time.Now()
				}
				wait(call, delay)
				continue
			}
		}
		switch {
		case rev == prev:
			return status.Error(codes.Aborted, "catalog changed during shard admission")
		case bytes.Equal(got, data):
			c.saved = got
			c.revision.Store(rev)
			return nil
		case ctx.Err() != nil && bytes.Equal(got, c.saved):
			c.revision.Store(rev)
			return status.FromContextError(ctx.Err()).Err()
		default:
			c.stop(lostWriter)
			return lostWriter
		}
	}
	return context.Cause(c.ctx)
}

func rejected(err error) bool {
	code := status.Code(err)
	var coded interface{ Code() codes.Code } // etcd client errors
	if errors.As(err, &coded) {
		code = coded.Code()
	}
	switch code {
	case codes.PermissionDenied, codes.Unauthenticated, codes.InvalidArgument:
		return true
	default:
		return false
	}
}

func (c *Cluster) saveProgress(op *spb.Operation, p *spb.RegionProgress) {
	if err := c.save(c.ctx, c.topology.Load()); err != nil && c.ctx.Err() == nil {
		// Keep the plan reserved if its terminal state wasn't accepted.
		// The other region may still need to reopen a sealed source.
		if p.Reason != "" {
			p.Reason += ". "
		}
		p.Reason += fmt.Sprintf("saving progress failed: %v", err)
		if op.Status == "DONE" {
			op.Status, c.active = "BLOCKED", op
		}
	}
}
