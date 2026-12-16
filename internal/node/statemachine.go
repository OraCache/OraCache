package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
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
	s             *store.Store
	replication   *replication.State
	outboxPending map[string]*atomic.Uint64
	readPaused    map[string]*atomic.Bool
	readChanged   chan struct{}
	snapshotMu    sync.RWMutex
	snapshots     map[string]preparedSnapshot
	importing     *snapshotImport
	snapshotLimit uint64
	reads         *ttl.Buffer
}

var _ shardraft.StateMachine = (*StateMachine)(nil)

// NewStateMachine wraps s. The store must be private to the Raft instance.
func NewStateMachine(s *store.Store, replication *replication.State) *StateMachine {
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
		reads: ttl.NewBuffer(ttl.DefaultBufferCapacity)}
}

func (m *StateMachine) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	if m.importing != nil {
		return nil, status.Error(codes.Unavailable, "replica is installing a replication snapshot")
	}
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	res := m.s.Peek(r.Key, r.Rev)
	switch res.Status {
	case store.GetHit:
		m.reads.Record(r.Key, res.Version.Rev)
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: res.Version.Rev, Data: res.Version.Data, LatestRev: res.LatestRev}, nil
	case store.GetVersionNotFound:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND, LatestRev: res.LatestRev}, nil
	default:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
	}
}

func (m *StateMachine) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	return m.put(r, 0)
}

func (m *StateMachine) put(r *pb.PutRequest, expiresAt int64) (*pb.PutResponse, error) {
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	// Store itself retains even an oversized last entry. The Raft adapter must
	// bound keys too, otherwise a single escaped key could exceed snapshot size.
	if int64(len(r.Key))+int64(len(r.Data))+96 > m.s.Config().MaxBytes {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
	if err := m.replication.CanWrite(); err != nil {
		return nil, err
	}
	var admit func([]string, []uint64, uint64) error
	if len(m.outboxPending) != 0 {
		admit = func(evicted []string, trimmed []uint64, rev uint64) error {
			return m.replication.EnqueuePut(r.Key, rev, r.Data, evicted, trimmed)
		}
	}
	var res store.PutResult
	var err error
	if expiresAt > 0 {
		res, err = m.s.PutWithExpirationAndAdmission(
			r.Key, r.Data, r.ExpectedRev, expiresAt, admit,
		)
	} else {
		res, err = m.s.PutWithAdmission(
			r.Key, r.Data, r.ExpectedRev, admit,
		)
	}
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
	default:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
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
	Replication json.RawMessage
	Import      *snapshotImport
}

// CaptureCheckpoint runs between applies. Both parts belong to the same
// committed index, including when the owner subsequently installs a snapshot.
func (m *StateMachine) CaptureCheckpoint() func(context.Context, io.Writer) error {
	encodeStore := m.s.CaptureCheckpoint()
	if !m.replication.Configured() {
		return encodeStore
	}
	replica := m.replication.Frozen()
	var importing *snapshotImport
	if m.importing != nil {
		frozen := *m.importing
		frozen.Data = frozen.Data[:len(frozen.Data):len(frozen.Data)]
		importing = &frozen
	}
	return func(ctx context.Context, w io.Writer) error {
		if _, err := io.WriteString(w, `{"Format":2,"Store":`); err != nil {
			return err
		}
		if err := encodeStore(ctx, w); err != nil {
			return err
		}
		data, err := replica.Checkpoint()
		if err != nil {
			return err
		}
		if _, err = io.WriteString(w, `,"Replication":`); err != nil {
			return err
		}
		if _, err = w.Write(data); err != nil {
			return err
		}
		if importing != nil {
			if _, err := io.WriteString(w, `,"Import":`); err != nil {
				return err
			}
			if err := json.NewEncoder(w).Encode(importing); err != nil {
				return err
			}
		}
		_, err = io.WriteString(w, "}")
		return err
	}
}

func (m *StateMachine) Checkpoint() ([]byte, error) {
	var buf bytes.Buffer
	err := m.CaptureCheckpoint()(context.Background(), &buf)
	return buf.Bytes(), err
}

func (m *StateMachine) Restore(data []byte) error {
	if !m.replication.Configured() {
		return m.s.Restore(data)
	}
	var c stateCheckpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return err
	}
	if c.Format != 2 {
		return fmt.Errorf("node: unsupported checkpoint format %d", c.Format)
	}
	restored, err := m.replication.Restored(c.Replication)
	if err != nil {
		return err
	}
	if c.Import != nil {
		point := &rpb.ResyncPoint{Generation: c.Import.Generation, Position: c.Import.Position}
		if restored.Config().SourceRegion == "" || uint64(len(c.Import.Data)) > m.snapshotLimit || restored.CheckSnapshotPoint(point) != nil {
			return fmt.Errorf("node: invalid in-progress replication snapshot")
		}
	}
	if restored.Config().SourceRegion != "" {
		err = m.s.RestoreReplica(c.Store)
	} else {
		err = m.s.Restore(c.Store)
	}
	if err != nil {
		return err
	}
	m.replication = restored
	m.importing = c.Import
	m.snapshotMu.Lock()
	clear(m.snapshots)
	m.snapshotMu.Unlock()
	m.updateOutboxMetrics()
	return nil
}

var errEmptyKey = status.Error(codes.InvalidArgument, "key must not be empty")
