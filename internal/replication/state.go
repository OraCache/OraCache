package replication

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Config describes fixed incoming or outgoing replication for one shard.
type Config struct {
	TargetRegions []string
	SourceRegion  string
	SourceGroupID string
	OutboxLimit   int // zero selects 10000 events
}

// StateOptions supplies the local group identity and stream configuration.
type StateOptions struct {
	Region  string
	ShardID uint32
	GroupID string
	Config  Config
}

type identity struct {
	Region  string
	ShardID uint32
	GroupID string
	Config  Config
}

type outboxItem struct {
	ID       uint64
	Key      string
	Mutation pb.Mutation
	Rev      uint64
	Data     []byte
}

// stateData is the private snapshot representation. Its JSON shape is stable.
type stateData struct {
	Format    int
	Identity  identity
	NextID    uint64
	AckedIDs  map[string]uint64
	Outbox    []outboxItem
	AppliedID uint64
}

// State owns the outbox and incoming position. All methods must be called by
// the Raft owner loop; State does not provide concurrent access.
// The zero value represents disabled replication.
type State struct {
	data stateData
}

func NewState(opts StateOptions) (*State, error) {
	rc := opts.Config
	if rc.OutboxLimit == 0 {
		rc.OutboxLimit = 10000
	}
	if rc.OutboxLimit < 1 {
		return nil, fmt.Errorf("replication: outbox limit must be positive")
	}
	rc.TargetRegions = slices.Clone(rc.TargetRegions)
	slices.Sort(rc.TargetRegions)
	ackedIDs := make(map[string]uint64, len(rc.TargetRegions))
	for _, target := range rc.TargetRegions {
		if target == "" || target == opts.Region || rc.SourceRegion != "" || rc.SourceGroupID != "" {
			return nil, fmt.Errorf("replication: outgoing targets must be other regions and cannot have an incoming stream")
		}
		if _, exists := ackedIDs[target]; exists {
			return nil, fmt.Errorf("replication: duplicate target region %q", target)
		}
		ackedIDs[target] = 0
	}
	if (rc.SourceRegion == "") != (rc.SourceGroupID == "") || (rc.SourceRegion != "" && rc.SourceRegion == opts.Region) {
		return nil, fmt.Errorf("replication: incoming stream needs a different source region and its group ID")
	}
	id := identity{Config: rc}
	if len(rc.TargetRegions) != 0 || rc.SourceRegion != "" {
		if opts.Region == "" || opts.GroupID == "" {
			return nil, fmt.Errorf("replication: region and group ID are required")
		}
		id.Region, id.ShardID, id.GroupID = opts.Region, opts.ShardID, opts.GroupID
	}
	return &State{data: stateData{Format: 1, Identity: id, AckedIDs: ackedIDs}}, nil
}

func (s *State) Config() Config {
	cfg := s.data.Identity.Config
	cfg.TargetRegions = slices.Clone(cfg.TargetRegions)
	return cfg
}

func (s *State) Configured() bool {
	return s.data.Identity.Region != ""
}

// Pending returns the number of entries awaiting this target's acknowledgment.
func (s *State) Pending(target string) uint64 {
	return s.data.NextID - s.data.AckedIDs[target]
}

func (s *State) CanWrite() error {
	cfg := s.data.Identity.Config
	if cfg.SourceRegion != "" {
		return status.Error(codes.FailedPrecondition, "replica region rejects client writes")
	}
	if len(cfg.TargetRegions) != 0 && (len(s.data.Outbox) >= cfg.OutboxLimit || s.data.NextID == math.MaxUint64) {
		return status.Error(codes.ResourceExhausted, "replication outbox is full or sequence exhausted")
	}
	return nil
}

// Enqueue records a successful cache mutation. The caller must check CanWrite
// before applying it, within the same Raft owner loop.
func (s *State) Enqueue(key string, mutation pb.Mutation, rev uint64, data []byte) {
	if len(s.data.AckedIDs) == 0 {
		return
	}
	s.data.NextID++
	s.data.Outbox = append(s.data.Outbox, outboxItem{
		ID: s.data.NextID, Key: key, Mutation: mutation, Rev: rev, Data: bytes.Clone(data),
	})
}

func (s *State) targetCursor(target string) (string, uint64, error) {
	// ACK commands written before target-specific delivery carried no region.
	if target == "" && len(s.data.AckedIDs) == 1 {
		target = s.data.Identity.Config.TargetRegions[0]
	}
	cursor, ok := s.data.AckedIDs[target]
	if !ok {
		return "", 0, status.Errorf(codes.FailedPrecondition, "replication target %q is not configured", target)
	}
	return target, cursor, nil
}

func (s *State) Peek(target string) (*pb.Entry, error) {
	_, cursor, err := s.targetCursor(target)
	if err != nil {
		return nil, err
	}
	if cursor == s.data.NextID {
		return nil, nil
	}
	item := s.data.Outbox[cursor+1-s.data.Outbox[0].ID]
	entry := &pb.Entry{Id: item.ID, Key: item.Key, Mutation: item.Mutation}
	switch item.Mutation {
	case pb.Mutation_MUTATION_PUT:
		entry.Versions = []*pb.Version{{Rev: item.Rev, Data: bytes.Clone(item.Data)}}
	case pb.Mutation_MUTATION_DELETE:
		entry.DeleteRev = item.Rev
	}
	return entry, nil
}

func (s *State) Acknowledge(target string, id uint64) error {
	target, cursor, err := s.targetCursor(target)
	if err != nil {
		return err
	}
	if id <= cursor {
		return nil
	}
	if id > s.data.NextID || id != cursor+1 {
		return status.Error(codes.FailedPrecondition, "outbox ACK must confirm the target's next item")
	}
	s.data.AckedIDs[target] = id
	if cursor+1 == s.data.Outbox[0].ID {
		discard := minimumCursor(s.data.AckedIDs, s.data.NextID) - cursor
		clear(s.data.Outbox[:discard])
		s.data.Outbox = s.data.Outbox[discard:]
	}
	return nil
}

func minimumCursor(cursors map[string]uint64, nextID uint64) uint64 {
	oldest := nextID
	for _, id := range cursors {
		oldest = min(oldest, id)
	}
	return oldest
}

func (s *State) Apply(req *pb.ReplicateRequest, apply func(*pb.Entry) error) (*pb.ReplicateResponse, error) {
	id := s.data.Identity
	if req == nil || id.Config.SourceRegion == "" || req.SourceRegion != id.Config.SourceRegion ||
		req.StreamId != id.Config.SourceGroupID || req.TargetRegion != id.Region || req.ShardId != id.ShardID {
		return nil, status.Error(codes.FailedPrecondition, "replication source, stream, region or shard mismatch")
	}
	if req.Entry == nil || req.Entry.Id == 0 || req.Entry.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "replication entry is required")
	}
	if req.Entry.Id <= s.data.AppliedID {
		return &pb.ReplicateResponse{AppliedId: s.data.AppliedID}, nil
	}
	if s.data.AppliedID == math.MaxUint64 || req.Entry.Id != s.data.AppliedID+1 {
		return nil, status.Error(codes.FailedPrecondition, "gap in replication stream")
	}
	if err := apply(req.Entry); err != nil {
		return nil, err
	}
	s.data.AppliedID = req.Entry.Id
	return &pb.ReplicateResponse{AppliedId: s.data.AppliedID}, nil
}

// Frozen returns a detached view for encoding after the next Raft apply.
func (s *State) Frozen() *State {
	data := s.data
	data.Outbox = slices.Clone(data.Outbox)
	data.AckedIDs = maps.Clone(data.AckedIDs)
	return &State{data: data}
}

func (s *State) Checkpoint() ([]byte, error) {
	return json.Marshal(s.data)
}

func (s *State) Restored(data []byte) (*State, error) {
	var r stateData
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	if r.Format == 0 {
		// Old snapshots describe a single target and contain key references.
		// Keep the old pending entries until that same target acknowledges them.
		var old struct {
			Identity struct {
				Config struct{ TargetRegion string }
			}
			AckedID uint64
		}
		if err := json.Unmarshal(data, &old); err != nil {
			return nil, err
		}
		r.Format = 1
		r.AckedIDs = make(map[string]uint64)
		if target := old.Identity.Config.TargetRegion; target != "" {
			r.Identity.Config.TargetRegions = []string{target}
			r.AckedIDs[target] = old.AckedID
		} else if old.AckedID != 0 {
			return nil, fmt.Errorf("replication: checkpoint has an ACK without a target")
		}
	}
	got, want := r.Identity, s.data.Identity
	targets := got.Config.TargetRegions
	if r.Format != 1 || got.Region != want.Region || got.ShardID != want.ShardID || got.GroupID != want.GroupID ||
		got.Config.SourceRegion != want.Config.SourceRegion || got.Config.SourceGroupID != want.Config.SourceGroupID ||
		got.Config.OutboxLimit != want.Config.OutboxLimit || !slices.Equal(targets, want.Config.TargetRegions) ||
		len(r.AckedIDs) != len(targets) || len(r.Outbox) > got.Config.OutboxLimit {
		return nil, fmt.Errorf("replication: invalid checkpoint or identity")
	}
	for _, target := range targets {
		if id, ok := r.AckedIDs[target]; !ok || id > r.NextID {
			return nil, fmt.Errorf("replication: invalid checkpoint cursor for %q", target)
		}
	}
	base := minimumCursor(r.AckedIDs, r.NextID)
	if uint64(len(r.Outbox)) != r.NextID-base {
		return nil, fmt.Errorf("replication: checkpoint outbox does not cover its cursors")
	}
	if (len(targets) == 0 && r.NextID != 0) || (got.Config.SourceRegion == "" && r.AppliedID != 0) {
		return nil, fmt.Errorf("replication: checkpoint has wrong role")
	}
	for i, item := range r.Outbox {
		if item.Key == "" || item.ID != base+uint64(i)+1 {
			return nil, fmt.Errorf("replication: invalid checkpoint outbox order")
		}
		switch item.Mutation {
		case pb.Mutation_MUTATION_PUT:
			if item.Rev != 0 {
				continue
			}
		case pb.Mutation_MUTATION_DELETE:
			if len(item.Data) == 0 {
				continue
			}
		case pb.Mutation_MUTATION_UNSPECIFIED:
			if item.Rev == 0 && len(item.Data) == 0 {
				continue
			}
		}
		return nil, fmt.Errorf("replication: invalid checkpoint outbox mutation")
	}
	return &State{data: r}, nil
}
