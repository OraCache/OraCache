// Package shardraft runs one in-memory replica of a Raft group.
// An Instance becomes leader or follower through elections, not configuration.
package shardraft

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"go.etcd.io/raft/v3"
	"google.golang.org/grpc"
)

type ReadMode uint8

const (
	// Linearizable reads require the leader, a quorum ReadIndex and local apply.
	Linearizable ReadMode = iota
	// Local reads use this replica's state and may be arbitrarily stale.
	Local
	// LeaderLocal reads the leader's applied state without a quorum round trip.
	// In bucket groups only routed Get opts out; an isolated leader may miss a move.
	LeaderLocal
)

type Peer struct {
	ID uint64 `json:"id"`
	// Address is an optional client RPC address used in NotLeader hints.
	Address string `json:"address"`
	// NodeID is the application's identity; RaftAddress is the transport URL.
	NodeID      string `json:"node_id"`
	RaftAddress string `json:"raft_address"`
}

// TimingStage identifies an observed operation inside the Raft instance.
type TimingStage uint8

const (
	StageApply TimingStage = iota
	StageReadIndex
	StageCheckpoint
	StageRestore
)

// Observer observes execution without changing Raft decisions. Methods must
// return promptly and be safe to call on the owner loop or transport workers.
// An observer may also implement RecordSnapshotSendError() for the subset of
// send errors that occurred while sending snapshots.
type Observer interface {
	ObserveDuration(TimingStage, time.Duration)
	RecordSendError()
}

const (
	DefaultMaxWireBytes int64 = 2 << 30
	maxCommandBytes           = 63 << 20
	wireOverhead              = 1 << 20
)

type Config struct {
	RegionID string
	ShardID  uint32
	// GroupID must uniquely identify this incarnation of the group.
	GroupID string
	PeerID  uint64
	Peers   []Peer
	// Join starts empty without Bootstrap. Peers are seed addresses, not voters.
	// The local identity must be new; an existing leader must add it as a learner.
	Join           bool
	ReadMode       ReadMode
	TickInterval   time.Duration
	ElectionTicks  int
	HeartbeatTicks int
	RequestTimeout time.Duration
	SendTimeout    time.Duration
	// SnapshotSendTimeout bounds outgoing MsgSnap transfers (zero uses SendTimeout)
	// and can extend the incoming stream budget beyond 60*SendTimeout.
	SnapshotSendTimeout time.Duration
	MaxPending          int
	// BoundedReplication limits outstanding appends and leaves queue space for heartbeats.
	BoundedReplication bool
	MaxCommandBytes    int
	// MaxWireBytes bounds an incoming Raft message, including snapshots. Zero selects the default.
	MaxWireBytes int64
	// IdempotencyPolicy identifies the opt-in v1 settings shared by all members.
	IdempotencyPolicy string
	IdempotencyBytes  int64
	// PartitionCount optionally validates the keys of protected proposals.
	// Zero delegates validation to the caller, which can use dynamic routing.
	PartitionCount uint32
	// StreamRecovery allows early arena release. RF3 may retain both arenas
	// until installation if another voter has not reported sufficient progress.
	// Requires a streaming transport and a machine supporting ReleaseForRestore.
	StreamRecovery bool
	// SnapshotEntries triggers an in-memory checkpoint and log compaction.
	// If both snapshot triggers are zero, the default is 10000 applied entries.
	// Normal checkpoints retain up to 500 preceding log entries for follower catch-up by default.
	SnapshotEntries uint64
	// SnapshotOnBootstrap checkpoints a prepared state machine before the first
	// learner joins a fresh, single-voter group.
	SnapshotOnBootstrap bool
	Logger              raft.Logger
	Observer            Observer
	TTL                 time.Duration
	// CompactEntries replaces the interval with a threshold including retained applied entries.
	CompactEntries uint64
	// RetainEntries is copied on construction; nil uses DefaultRetainEntries, zero keeps no tail.
	RetainEntries *uint64
}

const DefaultRetainEntries uint64 = 500

func (c Config) retained() uint64 {
	if c.RetainEntries != nil {
		return *c.RetainEntries
	}
	return DefaultRetainEntries
}

func (c Config) peerQueueSize() int {
	if c.BoundedReplication {
		return 32
	}
	return 8
}

func (c Config) normalized() (Config, error) {
	if c.RegionID == "" || c.GroupID == "" || c.PeerID == 0 || len(c.Peers) == 0 {
		return c, fmt.Errorf("region, group, nonzero peer ID and peers are required")
	}
	if c.ReadMode > LeaderLocal {
		return c, fmt.Errorf("unknown read mode %d", c.ReadMode)
	}
	seen := make(map[uint64]bool)
	if len(c.Peers) > maxKnownPeers {
		return c, fmt.Errorf("too many initial peers")
	}
	c.Peers = append([]Peer(nil), c.Peers...)
	sort.Slice(c.Peers, func(i, j int) bool { return c.Peers[i].ID < c.Peers[j].ID })
	for _, p := range c.Peers {
		data, _ := json.Marshal(p)
		if len(data) > 4096 {
			return c, fmt.Errorf("peer metadata exceeds 4096 bytes")
		}
		if p.ID == 0 || raft.IsLocalMsgTarget(p.ID) || seen[p.ID] {
			return c, fmt.Errorf("peer IDs must be nonzero, unique and not reserved by Raft")
		}
		seen[p.ID] = true
	}
	if !seen[c.PeerID] {
		return c, fmt.Errorf("local peer must belong to the initial configuration")
	}
	if c.SnapshotOnBootstrap && (c.Join || len(c.Peers) != 1) {
		return c, fmt.Errorf("bootstrap snapshot requires a new single-voter group")
	}
	if c.TickInterval == 0 {
		c.TickInterval = 100 * time.Millisecond
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 1
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 10
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 5 * time.Second
	}
	if c.SendTimeout == 0 {
		c.SendTimeout = time.Second
	}
	if c.SnapshotSendTimeout == 0 {
		c.SnapshotSendTimeout = c.SendTimeout
	}
	if c.MaxPending == 0 {
		c.MaxPending = 256
	}
	if c.MaxCommandBytes == 0 {
		c.MaxCommandBytes = 16 << 20
	}
	if c.RetainEntries != nil {
		c.RetainEntries = new(*c.RetainEntries)
	}
	if c.CompactEntries != 0 && (c.CompactEntries <= c.retained() || c.SnapshotEntries != 0) {
		return c, fmt.Errorf("compact-entries must exceed retain-entries and cannot be combined with snapshot-entries")
	}
	if c.SnapshotEntries == 0 && c.CompactEntries == 0 {
		c.SnapshotEntries = 10000
	}
	if c.MaxWireBytes == 0 {
		c.MaxWireBytes = DefaultMaxWireBytes
	}
	if c.TickInterval <= 0 || c.HeartbeatTicks <= 0 || c.ElectionTicks <= c.HeartbeatTicks ||
		c.RequestTimeout <= 0 || c.SendTimeout <= 0 || c.SnapshotSendTimeout <= 0 ||
		c.MaxPending < 1 || c.MaxCommandBytes < 1024 || c.MaxCommandBytes > maxCommandBytes {
		return c, fmt.Errorf("invalid timeout, election, queue or command-size configuration")
	}
	if c.MaxWireBytes < int64(c.MaxCommandBytes)+wireOverhead {
		return c, fmt.Errorf("Raft wire limit must fit the command limit plus message overhead")
	}
	if c.IdempotencyPolicy != "" && (c.IdempotencyBytes <= 0 || (c.PartitionCount != 0 && c.PartitionCount <= c.ShardID)) {
		return c, fmt.Errorf("invalid idempotency_v1 configuration")
	}

	if c.TTL < 0 {
		return c, fmt.Errorf("write TTL must be nonnegative")
	}
	return c, nil
}

// StateMachine must produce identical results for identical committed commands.
// Instance serializes every call, including reads, checkpoint and restore.
// No other component may mutate the supplied cache. Get must be read-only.
// Context cancellation of a client never cancels a committed mutation.
type StateMachine interface {
	Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error)
	Put(context.Context, *pb.PutRequest, ...grpc.CallOption) (*pb.PutResponse, error)
	Delete(context.Context, *pb.DeleteRequest, ...grpc.CallOption) (*pb.DeleteResponse, error)
	Checkpoint() ([]byte, error)
	Restore([]byte) error
}

// LocalCache is the equivalent in-process interface without gRPC call options.
type LocalCache interface {
	Get(context.Context, *pb.GetRequest) (*pb.GetResponse, error)
	Put(context.Context, *pb.PutRequest) (*pb.PutResponse, error)
	Delete(context.Context, *pb.DeleteRequest) (*pb.DeleteResponse, error)
	Checkpoint() ([]byte, error)
	Restore([]byte) error
}

// AdaptCache adapts a local cache, such as internal/cache.Server.
func AdaptCache(c LocalCache) StateMachine {
	adapter := localCacheAdapter{c}
	if capture, ok := c.(checkpointCapturer); ok {
		return struct {
			localCacheAdapter
			checkpointCapturer
		}{adapter, capture}
	}
	return adapter
}

// Capture runs on the owner between applies. The returned encoder must own
// a consistent read-only view, independent of all subsequent calls.
type checkpointCapturer interface {
	CaptureCheckpoint() func(context.Context, io.Writer) error
}

type localCacheAdapter struct{ LocalCache }

func (a localCacheAdapter) Get(ctx context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	return a.LocalCache.Get(ctx, r)
}
func (a localCacheAdapter) Put(ctx context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	return a.LocalCache.Put(ctx, r)
}
func (a localCacheAdapter) Delete(ctx context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	return a.LocalCache.Delete(ctx, r)
}

// ConfiguredStateMachine declares the immutable settings that determine the
// result of applying log entries. RaftConfig must be identical across the group.
type ConfiguredStateMachine interface {
	StateMachine
	RaftConfig() string
}

// Transport delivers serialized raftpb.Message bytes to the target's Step.
// Pass the group token through unchanged. For ConfiguredStateMachine it
// includes a fingerprint, while public membership and status keep GroupID.
// Send must honor ctx; nil means the receiver accepted the message, not commit.
// Instance owns bounded per-peer send queues; Transport may perform blocking IO.
// The caller owns transport resources and closes them after Instance stops.
type Transport interface {
	Send(ctx context.Context, group string, to uint64, data []byte) error
}

// MembershipTransport supports addresses learned through committed changes.
// ValidatePeer must be side-effect free; SetPeer must be safe with concurrent
// Send calls and must not perform blocking network IO. MemoryNetwork has no
// address registry to update, but implements these methods for uniformity.
type MembershipTransport interface {
	Transport
	ValidatePeer(Peer) error
	SetPeer(Peer) error
}

// LearnerChecker probes a new peer before admitting it to a configured FSM.
// Network I/O runs on the caller, outside the Raft owner loop.
type LearnerChecker interface {
	CheckLearner(ctx context.Context, group string, peer Peer) error
}

// CheckpointStats describes the last successfully published local checkpoint.
// Bytes is the encoded size of a Checkpoint-path snapshot; a streamed image is
// not encoded at publication, so it is 0 there.
type CheckpointStats struct {
	Index                      uint64
	Bytes                      int
	StartUnixNano, EndUnixNano int64
	CaptureNanos               int64
}

type Status struct {
	LastCheckpoint CheckpointStats `json:",omitzero"`
	RegionID       string
	ShardID        uint32
	GroupID        string
	PeerID         uint64
	Role           string
	Term           uint64
	LeaderID       uint64
	CommitIndex    uint64
	AppliedIndex   uint64
	SnapshotIndex  uint64
	LastIndex      uint64
	IsLearner      bool
	Member         bool
	Recovering     bool `json:",omitempty"`
	leaderUntil    time.Time
	// Ready requires a fresh leader commit observation on followers.
	// It is not a promise of freshness or current quorum availability.
	Ready              bool
	Running            bool
	LastError          string
	IdempotencyEnabled bool
	IdempotencyClock   uint64 `json:",omitzero"` // replicated cutoff; distinct from the TTL clock
}
