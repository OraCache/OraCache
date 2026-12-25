package replication

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const DefaultOutboxBytesLimit int64 = 128 << 20

// Config describes fixed incoming or outgoing replication for one shard.
type Config struct {
	TargetRegions    []string
	SourceRegion     string
	SourceGroupID    string
	OutboxLimit      int   // zero selects 10000 events
	ReadLagLimit     int   // zero selects half the outbox limit
	OutboxBytesLimit int64 // zero selects DefaultOutboxBytesLimit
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
	Version  *int64 `json:",omitempty"`

	endOffset uint64 // cumulative JSON size of entries, with one separator per entry
}

func (item outboxItem) encodedSize() uint64 {
	// All fields have infallible JSON encodings. Let encoding/json account for
	// key escaping and metadata, and size the payload without encoding it.
	payload := item.Data
	item.Data = nil
	metadata, _ := json.Marshal(item)
	size := len(metadata)
	if payload != nil {
		size += base64.StdEncoding.EncodedLen(len(payload)) + 2 - len("null")
	}
	return uint64(size)
}

// stateData is the private snapshot representation. Its JSON shape is stable.
type stateData struct {
	Format            int
	Identity          identity
	NextID            uint64
	AckedIDs          map[string]uint64
	Outbox            []outboxItem
	AppliedID         uint64
	AppliedGeneration uint64
	AbortedGeneration uint64
	InstalledCut      uint64
	Sync              map[string]targetSync
}

// State owns the outbox and incoming position. All methods must be called by
// the Raft owner loop; State does not provide concurrent access.
// The zero value represents disabled replication.
type State struct {
	data       stateData
	outboxBase uint64 // end offset of the last pruned entry
}

func NewState(opts StateOptions) (*State, error) {
	rc := opts.Config
	if rc.OutboxLimit == 0 {
		rc.OutboxLimit = 10000
	}
	if rc.OutboxLimit < 1 {
		return nil, fmt.Errorf("replication: outbox limit must be positive")
	}
	if rc.OutboxBytesLimit == 0 {
		rc.OutboxBytesLimit = DefaultOutboxBytesLimit
	}
	if rc.OutboxBytesLimit < 1 {
		return nil, fmt.Errorf("replication: outbox bytes limit must be positive")
	}
	if rc.ReadLagLimit == 0 {
		rc.ReadLagLimit = max(1, rc.OutboxLimit/2)
	}
	if rc.ReadLagLimit < 1 || rc.ReadLagLimit > rc.OutboxLimit {
		return nil, fmt.Errorf("replication: read lag limit must be within the outbox limit")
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
	return &State{data: stateData{Format: 1, Identity: id, AckedIDs: ackedIDs, Sync: make(map[string]targetSync)}}, nil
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

func (s *State) CanWrite() error { return s.CanWriteN(1) }

// Empty returns fresh replication state with the same stream identity.
func (s *State) Empty() *State {
	acked := make(map[string]uint64, len(s.data.AckedIDs))
	for target := range s.data.AckedIDs {
		acked[target] = 0
	}
	return &State{data: stateData{
		Format: 1, Identity: s.data.Identity, AckedIDs: acked,
		Sync: make(map[string]targetSync),
	}}
}

// CanWriteN checks that the replication sequence can fit the whole batch.
// Outbox retention is bounded independently and lagging replicas resync.
func (s *State) CanWriteN(count uint64) error {
	return s.canWrite(count)
}

func (s *State) canWrite(count uint64) error {
	cfg := s.data.Identity.Config
	if cfg.SourceRegion != "" {
		return status.Error(codes.FailedPrecondition, "replica region rejects client writes")
	}
	if len(cfg.TargetRegions) != 0 && count > math.MaxUint64-s.data.NextID {
		return status.Error(codes.ResourceExhausted, "replication sequence exhausted")
	}
	return nil
}

// Enqueue records a successful cache mutation. The caller must check CanWrite
// before applying it, within the same Raft owner loop.
func (s *State) Enqueue(key string, mutation pb.Mutation, rev uint64, data []byte) {
	if len(s.data.AckedIDs) == 0 {
		return
	}
	s.appendMutation(key, mutation, rev, data, nil)
	s.finishEnqueue(data)
}

// EnqueuePut checks the whole change before appending it. Deletes precede the
// put so targets with more memory or versions also drop the source's victims.
func (s *State) EnqueuePut(key string, rev uint64, data []byte, version *int64, evicted []string, trimmed []uint64) error {
	if err := s.canWrite(uint64(len(evicted)) + uint64(len(trimmed)) + 1); err != nil {
		return err
	}
	if len(s.data.AckedIDs) == 0 {
		return nil
	}
	if key == "" || slices.Contains(evicted, "") {
		return status.Error(codes.InvalidArgument, "replication key is required")
	}
	for _, victim := range evicted {
		s.appendMutation(victim, pb.Mutation_MUTATION_DELETE, 0, nil, nil)
	}
	for _, oldRev := range trimmed {
		s.appendMutation(key, pb.Mutation_MUTATION_DELETE, oldRev, nil, nil)
	}
	s.appendMutation(key, pb.Mutation_MUTATION_PUT, rev, data, version)
	s.finishEnqueue(data)
	return nil
}

// EnqueueDeletes records a batch of whole-key deletions, such as a TTL sweep.
func (s *State) EnqueueDeletes(keys []string) error {
	if err := s.canWrite(uint64(len(keys))); err != nil {
		return err
	}
	if len(keys) == 0 || len(s.data.AckedIDs) == 0 {
		return nil
	}
	if slices.Contains(keys, "") {
		return status.Error(codes.InvalidArgument, "replication key is required")
	}
	for _, key := range keys {
		s.appendMutation(key, pb.Mutation_MUTATION_DELETE, 0, nil, nil)
	}
	s.finishEnqueue(nil)
	return nil
}

func (s *State) appendMutation(key string, mutation pb.Mutation, rev uint64, data []byte, version *int64) {
	s.data.NextID++
	item := outboxItem{ID: s.data.NextID, Key: key, Mutation: mutation, Rev: rev, Data: data}
	if version != nil {
		item.Version = new(*version)
	}
	if n := len(s.data.Outbox); n > 0 {
		item.endOffset = s.data.Outbox[n-1].endOffset
	}
	item.endOffset += item.encodedSize() + 1
	s.data.Outbox = append(s.data.Outbox, item)
}

func (s *State) finishEnqueue(data []byte) {
	s.updateLag()
	s.pruneOutbox()
	if n := len(s.data.Outbox); n > 0 {
		s.data.Outbox[n-1].Data = bytes.Clone(data)
	}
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
	target, cursor, err := s.targetCursor(target)
	if err != nil {
		return nil, err
	}
	if s.NeedsSnapshot(target) || cursor == s.data.NextID {
		return nil, nil
	}
	item := s.data.Outbox[cursor+1-s.data.Outbox[0].ID]
	entry := &pb.Entry{Id: item.ID, Key: item.Key, Mutation: item.Mutation}
	switch item.Mutation {
	case pb.Mutation_MUTATION_PUT:
		entry.Versions = []*pb.Version{{Rev: item.Rev, Data: bytes.Clone(item.Data)}}
		if item.Version != nil {
			entry.Versions[0].Version = new(*item.Version)
		}
	case pb.Mutation_MUTATION_DELETE:
		entry.DeleteRev = item.Rev
	}
	return entry, nil
}

func (s *State) Acknowledge(target string, id, generation uint64) error {
	target, cursor, err := s.targetCursor(target)
	if err != nil {
		return err
	}
	progress := s.data.Sync[target]
	if progress.Generation != generation || s.NeedsSnapshot(target) {
		return status.Error(codes.FailedPrecondition, "outbox ACK belongs to a stale replication attempt")
	}
	if id <= cursor {
		return nil
	}
	if id > s.data.NextID || id != cursor+1 {
		return status.Error(codes.FailedPrecondition, "outbox ACK must confirm the target's next item")
	}
	s.data.AckedIDs[target] = id
	s.advanceReadiness(target)
	s.pruneOutbox()
	return nil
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
	if req.Generation != s.data.AppliedGeneration {
		return nil, status.Error(codes.FailedPrecondition, "replication generation mismatch")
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
	data.Sync = maps.Clone(data.Sync)
	return &State{data: data, outboxBase: s.outboxBase}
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
	if r.Sync == nil {
		r.Sync = make(map[string]targetSync)
	}
	if got.Config.ReadLagLimit == 0 {
		got.Config.ReadLagLimit = want.Config.ReadLagLimit
		r.Identity.Config.ReadLagLimit = want.Config.ReadLagLimit
	}
	if got.Config.OutboxBytesLimit == 0 {
		got.Config.OutboxBytesLimit = want.Config.OutboxBytesLimit
		r.Identity.Config.OutboxBytesLimit = want.Config.OutboxBytesLimit
	}
	targets := got.Config.TargetRegions
	if r.Format != 1 || got.Region != want.Region || got.ShardID != want.ShardID || got.GroupID != want.GroupID ||
		got.Config.SourceRegion != want.Config.SourceRegion || got.Config.SourceGroupID != want.Config.SourceGroupID ||
		got.Config.OutboxLimit != want.Config.OutboxLimit || got.Config.ReadLagLimit != want.Config.ReadLagLimit ||
		got.Config.OutboxBytesLimit != want.Config.OutboxBytesLimit || !slices.Equal(targets, want.Config.TargetRegions) ||
		len(r.AckedIDs) != len(targets) || len(r.Outbox) > got.Config.OutboxLimit {
		return nil, fmt.Errorf("replication: invalid checkpoint or identity")
	}
	for _, target := range targets {
		if id, ok := r.AckedIDs[target]; !ok || id > r.NextID {
			return nil, fmt.Errorf("replication: invalid checkpoint cursor for %q", target)
		}
	}
	for target, progress := range r.Sync {
		_, exists := r.AckedIDs[target]
		if !exists || progress.Cut > r.NextID || progress.ReadyAt > r.NextID || progress.Phase > catchingUp ||
			(progress.Phase != streaming && !progress.ReadPaused) ||
			(progress.Phase == sendingSnapshot && progress.Generation == 0) ||
			(progress.Phase == catchingUp && (progress.Generation == 0 || progress.ReadyAt <= r.AckedIDs[target])) {
			return nil, fmt.Errorf("replication: invalid checkpoint recovery for %q", target)
		}
	}
	if r.InstalledCut > r.AppliedID || (got.Config.SourceRegion == "" && (r.AppliedGeneration != 0 || r.AbortedGeneration != 0)) {
		return nil, fmt.Errorf("replication: invalid checkpoint applied generation")
	}
	base := (&State{data: r}).retainedThrough()
	if uint64(len(r.Outbox)) != r.NextID-base {
		return nil, fmt.Errorf("replication: checkpoint outbox does not cover its cursors")
	}
	if (len(targets) == 0 && r.NextID != 0) || (got.Config.SourceRegion == "" && r.AppliedID != 0) {
		return nil, fmt.Errorf("replication: checkpoint has wrong role")
	}
	var offset uint64
	for i := range r.Outbox {
		item := &r.Outbox[i]
		if item.Key == "" || item.ID != base+uint64(i)+1 {
			return nil, fmt.Errorf("replication: invalid checkpoint outbox order")
		}
		offset += item.encodedSize() + 1
		item.endOffset = offset
		switch item.Mutation {
		case pb.Mutation_MUTATION_PUT:
			if item.Rev != 0 {
				continue
			}
		case pb.Mutation_MUTATION_DELETE:
			if len(item.Data) == 0 && item.Version == nil {
				continue
			}
		case pb.Mutation_MUTATION_UNSPECIFIED:
			if item.Rev == 0 && len(item.Data) == 0 && item.Version == nil {
				continue
			}
		}
		return nil, fmt.Errorf("replication: invalid checkpoint outbox mutation")
	}
	restored := &State{data: r}
	// Older checkpoints may contain a queue larger than the current byte limit.
	if restored.outboxExceedsByteLimit(base) {
		restored.updateLag()
		restored.pruneOutbox()
	}
	return restored, nil
}
