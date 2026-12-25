package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
	"sync/atomic"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/internal/mutation"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/ttl"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StateMachine adapts the versioned LRU store to shardraft.StateMachine.
//
// Get reads without directly changing LRU. Successful reads are buffered
// and applied through the master's Raft log to update LRU and expiration.
//
// Revisions are the store's global sequence: strictly increasing and never
// reused, but not dense per key. expected_rev follows the protobuf contract
// (0 means "key must not exist").
type StateMachine struct {
	s                  *store.Store
	replication        *replication.State
	outboxPending      map[string]*atomic.Uint64
	readPaused         map[string]*atomic.Bool
	readChanged        chan struct{}
	snapshotMu         sync.RWMutex
	snapshots          map[string]preparedSnapshot
	importing          *snapshotImport
	snapshotLimit      uint64
	reads              *ttl.Buffer
	idempotency        map[string]idempotencyRecord
	idempotencyBytes   int64
	observeIdempotency func(string)
}

var _ shardraft.StateMachine = (*StateMachine)(nil)

// NewStateMachine wraps s. The store must be private to the Raft instance.
func NewStateMachine(s *store.Store, replication *replication.State) *StateMachine {
	return newStateMachine(s, replication, ttl.NewBuffer(ttl.DefaultBufferCapacity))
}

func newStateMachine(s *store.Store, replication *replication.State, reads *ttl.Buffer) *StateMachine {
	pending := make(map[string]*atomic.Uint64)
	paused := make(map[string]*atomic.Bool)
	for _, target := range replication.Config().TargetRegions {
		pending[target] = new(atomic.Uint64)
		pending[target].Store(replication.Pending(target))
		paused[target] = new(atomic.Bool)
		paused[target].Store(replication.ReadPaused(target))
	}
	return &StateMachine{s: s, replication: replication, outboxPending: pending, readPaused: paused,
		readChanged: make(chan struct{}, 1),
		snapshots:   make(map[string]preparedSnapshot), snapshotLimit: uint64(shardraft.DefaultMaxWireBytes),
		reads: reads, observeIdempotency: func(string) {}}
}

func (m *StateMachine) RaftConfig() string {
	c := m.s.Config()
	return fmt.Sprintf("fixed/v1 %q %d %d %d", c.StaleVersionPolicy, c.MaxBytes, c.MaxVersions, c.MaxValueBytes)
}

func (m *StateMachine) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	return m.get(r, m.s.Peek)
}

func (m *StateMachine) GetBorrowed(_ context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	return m.get(r, m.s.PeekBorrowed)
}

func (m *StateMachine) get(r *pb.GetRequest, peek func(string, uint64) store.GetResult) (*pb.GetResponse, error) {
	if m.importing != nil {
		return nil, status.Error(codes.Unavailable, "replica is installing a replication snapshot")
	}
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	res := peek(r.Key, r.Rev)
	switch res.Status {
	case store.GetHit:
		m.reads.Record(r.Key, res.Version.Rev)
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: res.Version.Rev, Data: res.Version.Data, LatestRev: res.LatestRev, Version: res.Version.Timestamp}, nil
	case store.GetVersionNotFound:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND, LatestRev: res.LatestRev}, nil
	default:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS, LatestRev: res.LatestRev}, nil
	}
}

func (m *StateMachine) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	return m.put(r, 0)
}

func (m *StateMachine) put(r *pb.PutRequest, expiresAt int64) (*pb.PutResponse, error) {
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	// Reject oversized keys before reserving replication capacity.
	if store.SingleVersionBytes(r.Key, r.Data) > m.s.Config().MaxBytes {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
	if err := m.replication.CanWrite(); err != nil {
		return nil, err
	}
	// Admission and the store mutation run in the same Raft apply. Reserve the
	// entire change, including LRU victims, before any values or revs change.
	var admit func(store.PutPlan) error
	if len(m.outboxPending) != 0 {
		admit = func(p store.PutPlan) error {
			return m.replication.EnqueuePut(r.Key, p.Rev, r.Data, p.Timestamp, p.Evicted, p.Trimmed)
		}
	}
	res, err := m.s.PutVersionedPlanned(r.Key, r.Data, r.ExpectedRev, r.Version, expiresAt, admit)
	if err != nil {
		if errors.Is(err, store.ErrRevisionsExhausted) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		return nil, err
	}
	switch res.Status {
	case store.PutOK:
		m.updateOutboxMetrics()
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: res.Rev}, nil
	case store.PutConflict:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT, Rev: res.Rev}, nil
	case store.PutIgnored:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_IGNORED, Rev: res.Rev}, nil
	case store.PutUnchanged:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: res.Rev}, nil
	default:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
}

func (m *StateMachine) putTooLarge(r *pb.PutRequest) bool {
	cfg := m.s.Config()
	return len(r.Data) > cfg.MaxValueBytes || store.SingleVersionBytes(r.Key, r.Data) > cfg.MaxBytes
}

func (m *StateMachine) Delete(_ context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	if err := m.replication.CanWrite(); err != nil {
		return nil, err
	}
	if m.s.Delete(r.Key, r.Rev) {
		m.replication.Enqueue(r.Key, rpb.Mutation_MUTATION_DELETE, r.Rev, nil)
		m.updateOutboxMetrics()
		return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_DELETED}, nil
	}
	return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_NOT_FOUND}, nil
}

type stateCheckpoint struct {
	Format      int
	Store       json.RawMessage
	Replication json.RawMessage              `json:",omitempty"`
	Idempotency map[string]idempotencyRecord `json:",omitempty"`
	Import      *snapshotImport
}

// CaptureCheckpoint freezes the store, outbox and replay results at the same
// committed index. The Raft worker serializes the frozen state off the owner loop.
func (m *StateMachine) CaptureCheckpoint() func(context.Context, io.Writer) error {
	encodeStore := m.s.CaptureCheckpoint()
	hasReplication := m.replication.Configured()
	if !hasReplication && len(m.idempotency) == 0 {
		return encodeStore
	}
	var replica *replication.State
	if hasReplication {
		replica = m.replication.Frozen()
	}
	// Response bytes are immutable after apply. Only the map can change.
	records := maps.Clone(m.idempotency)
	header := `{"Format":2,"Store":`
	if len(records) != 0 {
		header = `{"Format":3,"Store":`
	}
	var importing *snapshotImport
	if m.importing != nil {
		frozen := *m.importing
		frozen.Data = frozen.Data[:len(frozen.Data):len(frozen.Data)]
		importing = &frozen
	}
	return func(ctx context.Context, w io.Writer) error {
		if _, err := io.WriteString(w, header); err != nil {
			return err
		}
		if err := encodeStore(ctx, w); err != nil {
			return err
		}
		if replica != nil {
			data, err := replica.Checkpoint()
			if err != nil {
				return err
			}
			if _, err := io.WriteString(w, `,"Replication":`); err != nil {
				return err
			}
			if _, err := w.Write(data); err != nil {
				return err
			}
		}
		if len(records) != 0 {
			data, err := json.Marshal(records)
			if err != nil {
				return err
			}
			if _, err := io.WriteString(w, `,"Idempotency":`); err != nil {
				return err
			}
			if _, err := w.Write(data); err != nil {
				return err
			}
		}
		if importing != nil {
			if _, err := io.WriteString(w, `,"Import":`); err != nil {
				return err
			}
			if err := json.NewEncoder(w).Encode(importing); err != nil {
				return err
			}
		}
		_, err := io.WriteString(w, "}")
		return err
	}
}

func (m *StateMachine) Checkpoint() ([]byte, error) {
	var buf bytes.Buffer
	err := m.CaptureCheckpoint()(context.Background(), &buf)
	return buf.Bytes(), err
}

func (m *StateMachine) Restore(data []byte) error {
	var c stateCheckpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return err
	}
	bare := len(c.Store) == 0
	if bare && (c.Format == 1 || c.Format == 2 || c.Format == 4) {
		// Store checkpoints are bare; only V1 was supported for a legacy
		// upgrade into a replication-configured group.
		if !m.replication.Configured() || c.Format == 1 {
			c.Store = data
		}
	} else if c.Format == 1 {
		return fmt.Errorf("node: unsupported replication checkpoint format %d", c.Format)
	}
	if len(c.Store) == 0 || c.Format < 1 || (!bare && c.Format > 3) {
		return fmt.Errorf("node: invalid checkpoint format %d", c.Format)
	}
	restored := m.replication
	if len(c.Replication) != 0 {
		var err error
		restored, err = m.replication.Restored(c.Replication)
		if err != nil {
			return err
		}
	} else if c.Format != 1 && m.replication.Configured() {
		return errors.New("node: missing replication checkpoint")
	} else if c.Format == 1 && m.replication.Configured() {
		restored = m.replication.Empty()
	}
	var bytes int64
	for id, record := range c.Idempotency {
		if len(id) != 64 || record.Expires == 0 || len(record.Response) == 0 || len(record.Response) > 15*1000 {
			return errors.New("node: invalid idempotency checkpoint record")
		}
		bytes += mutation.RecordCost(len(record.Response))
	}
	if c.Import != nil {
		point := &rpb.ResyncPoint{Generation: c.Import.Generation, Position: c.Import.Position}
		if restored.Config().SourceRegion == "" || uint64(len(c.Import.Data)) > m.snapshotLimit || restored.CheckSnapshotPoint(point) != nil {
			return fmt.Errorf("node: invalid in-progress replication snapshot")
		}
	}
	var err error
	if restored.Config().SourceRegion != "" {
		err = m.s.RestoreReplica(c.Store)
	} else {
		err = m.s.Restore(c.Store)
	}
	if err != nil {
		return err
	}
	m.idempotency, m.idempotencyBytes = c.Idempotency, bytes
	m.replication = restored
	m.importing = c.Import
	m.snapshotMu.Lock()
	clear(m.snapshots)
	m.snapshotMu.Unlock()
	m.updateOutboxMetrics()
	return nil
}

var errEmptyKey = status.Error(codes.InvalidArgument, "key must not be empty")
