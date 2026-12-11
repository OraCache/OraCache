package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"sync/atomic"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StateMachine adapts the versioned LRU store to shardraft.StateMachine.
//
// Determinism contract for replication: Raft serves Get on one replica only,
// while Put and Delete are applied on all replicas. Get therefore uses
// Store.Peek and never promotes a key. LRU order, and so eviction, is driven
// exclusively by replicated writes. Reading a key does not keep it alive; this
// is a documented PoC semantic (see docs/architecture).
//
// Revisions are the store's global sequence: strictly increasing and never
// reused, but not dense per key. expected_rev follows the protobuf contract
// (0 means "key must not exist").
type StateMachine struct {
	s                  *store.Store
	replication        *replication.State
	outboxPending      atomic.Int64
	idempotency        map[string]idempotencyRecord
	idempotencyBytes   int64
	idempotencyMetrics *prometheus.CounterVec
}

var _ shardraft.StateMachine = (*StateMachine)(nil)

// NewStateMachine wraps s. The store must be private to the Raft instance.
func NewStateMachine(s *store.Store, replication *replication.State) *StateMachine {
	return &StateMachine{s: s, replication: replication}
}

func (m *StateMachine) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	res := m.s.Peek(r.Key, r.Rev)
	switch res.Status {
	case store.GetHit:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: res.Version.Rev, Data: res.Version.Data, LatestRev: res.LatestRev}, nil
	case store.GetVersionNotFound:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND, LatestRev: res.LatestRev}, nil
	default:
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
	}
}

func (m *StateMachine) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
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
	res, err := m.s.Put(r.Key, r.Data, r.ExpectedRev)
	if err != nil {
		if errors.Is(err, store.ErrRevisionsExhausted) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		return nil, err
	}
	switch res.Status {
	case store.PutOK:
		if err := m.replication.Enqueue(r.Key); err != nil {
			return nil, err
		}
		m.outboxPending.Store(int64(m.replication.Pending()))
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: res.Rev}, nil
	case store.PutConflict:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT, Rev: res.Rev}, nil
	default:
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
}

func (m *StateMachine) putTooLarge(r *pb.PutRequest) bool {
	cfg := m.s.Config()
	return len(r.Data) > cfg.MaxValueBytes || int64(len(r.Key))+int64(len(r.Data))+96 > cfg.MaxBytes
}

func (m *StateMachine) Delete(_ context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	if r.GetKey() == "" {
		return nil, errEmptyKey
	}
	if err := m.replication.CanWrite(); err != nil {
		return nil, err
	}
	if m.s.Delete(r.Key, r.Rev) {
		if err := m.replication.Enqueue(r.Key); err != nil {
			return nil, err
		}
		m.outboxPending.Store(int64(m.replication.Pending()))
		return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_DELETED}, nil
	}
	return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_NOT_FOUND}, nil
}

type stateCheckpoint struct {
	Format      int
	Store       json.RawMessage
	Replication json.RawMessage              `json:",omitempty"`
	Idempotency map[string]idempotencyRecord `json:",omitempty"`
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
	switch c.Format {
	case 1:
		c.Store = data
	case 2, 3:
	default:
		return fmt.Errorf("node: unsupported checkpoint format %d", c.Format)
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
		bytes += recordCost(len(record.Response))
	}
	if err := m.s.Restore(c.Store); err != nil {
		return err
	}
	m.idempotency, m.idempotencyBytes = c.Idempotency, bytes
	m.replication = restored
	m.outboxPending.Store(int64(restored.Pending()))
	return nil
}

var errEmptyKey = status.Error(codes.InvalidArgument, "key must not be empty")
