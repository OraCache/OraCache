package node

import (
	"context"
	"crypto/sha256"
	"errors"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/mutation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type idempotencyRecord struct {
	Fingerprint [sha256.Size]byte
	Expires     uint64
	Response    []byte
}

// ApplyIdempotent runs on the Raft owner loop after the command commits.
func (m *StateMachine) ApplyIdempotent(req proto.Message, clock uint64, budget int64) (proto.Message, error) {
	req, expiresAt := mutation.UnwrapTTL(req)
	r, err := mutation.Identify(req)
	if err != nil {
		return nil, err
	}
	if previous, ok := m.idempotency[r.ID]; ok {
		if previous.Fingerprint != r.Fingerprint {
			m.observeIdempotency("key_conflict")
			return nil, mutation.Reused()
		}
		m.observeIdempotency("replay")
		if err := proto.Unmarshal(previous.Response, r.Reply); err != nil {
			return nil, err
		}
		return r.Reply, nil
	}
	refuse := func(reason string) (proto.Message, error) {
		m.observeIdempotency("capacity_refused")
		return nil, status.Error(codes.ResourceExhausted, reason)
	}
	if mutation.RecordCost(r.MaxResponse) > budget-m.idempotencyBytes {
		return refuse("idempotency registry is full")
	}
	var writes int
	for _, put := range r.Puts {
		if put.GetKey() == "" {
			return nil, errEmptyKey
		}
		if !m.putTooLarge(put) {
			writes++
		}
	}
	var events uint64
	if r.Delete != nil {
		events = 1
	} else if writes != 0 && len(m.outboxPending) != 0 {
		// A put may trim one version and evict keys. Each key that existed
		// before the batch can be evicted once; later victims must have been
		// inserted in this batch. The remaining events are puts and trims.
		events = uint64(m.s.Stats().Keys) + 3*uint64(writes)
	}
	if err := m.replication.CanWriteN(events); err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			m.observeIdempotency("capacity_refused")
		}
		return nil, err
	}
	if !m.s.CanAllocateRevisions(writes) {
		return refuse("store revision sequence exhausted")
	}

	var reply proto.Message
	switch req.(type) {
	case *pb.DeleteRequest:
		reply, err = m.Delete(context.Background(), r.Delete)
	case *pb.PutRequest:
		reply, err = m.putIdempotentItem(r.Puts[0], expiresAt)
	case *pb.BatchPutRequest:
		batch := &pb.BatchPutResponse{Items: make([]*pb.PutResponse, 0, len(r.Puts))}
		for _, put := range r.Puts {
			item, putErr := m.putIdempotentItem(put, expiresAt)
			if putErr != nil {
				// Preflight covered all expected errors. Never return an
				// application refusal after a partially applied batch.
				return nil, errors.New("idempotent batch invariant violated")
			}
			batch.Items = append(batch.Items, item)
		}
		reply = batch
	}
	if err != nil {
		return nil, err
	}
	encoded, err := proto.Marshal(reply)
	if err != nil {
		return nil, err
	}
	if m.idempotency == nil {
		m.idempotency = make(map[string]idempotencyRecord)
	}
	m.idempotency[r.ID] = idempotencyRecord{Fingerprint: r.Fingerprint, Expires: mutation.ExpiresAt(clock), Response: encoded}
	m.idempotencyBytes += mutation.RecordCost(len(encoded))
	return reply, nil
}

func (m *StateMachine) putIdempotentItem(put *pb.PutRequest, expiresAt int64) (*pb.PutResponse, error) {
	if m.putTooLarge(put) {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
	return m.put(put, expiresAt)
}

// HasIdempotencyRecords reports whether the replicated logical clock has work.
func (m *StateMachine) HasIdempotencyRecords() bool { return len(m.idempotency) != 0 }

// ExpireIdempotencyRecords applies a committed logical-clock cutoff.
func (m *StateMachine) ExpireIdempotencyRecords(cutoff uint64) {
	for id, record := range m.idempotency {
		if record.Expires <= cutoff {
			delete(m.idempotency, id)
			m.idempotencyBytes -= mutation.RecordCost(len(record.Response))
		}
	}
}
