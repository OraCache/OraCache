package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const retentionSeconds = 300

type writeKind byte

const (
	protectedPut writeKind = 1 + iota
	protectedDelete
	protectedBatchPut
)

type idempotencyRecord struct {
	Fingerprint [sha256.Size]byte
	Expires     uint64
	Response    []byte
}

// Includes the JSON map key (hex SHA-256), fixed fields, worst-case digest
// encoding and base64 expansion of the complete protobuf response.
func recordCost(responseBytes int) int64 {
	return 320 + int64(4*((responseBytes+2)/3))
}

func canonicalPut(r *pb.PutRequest) *pb.PutRequest {
	return &pb.PutRequest{Key: r.Key, Data: r.Data, ExpectedRev: r.ExpectedRev}
}

// ApplyIdempotent runs on the Raft owner loop after the command commits.
func (m *StateMachine) ApplyIdempotent(req proto.Message, clock uint64, budget int64) (proto.Message, error) {
	// The leader's deadline is replicated with the first write, but it is
	// not part of the client fingerprint: a retry can propose a new deadline.
	var expiresAt int64
	switch wrapped := req.(type) {
	case *spb.PutWithExpirationRequest:
		req, expiresAt = wrapped.GetRequest(), wrapped.GetExpiresAtUnixMs()
	case *spb.BatchPutWithExpirationRequest:
		req, expiresAt = wrapped.GetRequest(), wrapped.GetExpiresAtUnixMs()
	}
	var key string
	var canonical, reply proto.Message
	var kind writeKind
	var puts []*pb.PutRequest
	var deletion *pb.DeleteRequest
	var maxResponse int
	switch r := req.(type) {
	case *pb.PutRequest:
		key, kind = r.GetIdempotencyKey(), protectedPut
		canonical, reply = canonicalPut(r), &pb.PutResponse{}
		puts, maxResponse = []*pb.PutRequest{r}, 13
	case *pb.DeleteRequest:
		key, kind = r.GetIdempotencyKey(), protectedDelete
		deletion = &pb.DeleteRequest{Key: r.Key, Rev: r.Rev}
		canonical, reply, maxResponse = deletion, &pb.DeleteResponse{}, 2
	case *pb.BatchPutRequest:
		key, kind, puts = r.GetIdempotencyKey(), protectedBatchPut, r.Items
		items := make([]*pb.PutRequest, len(puts))
		for i, item := range puts {
			items[i] = canonicalPut(item)
		}
		canonical, reply, maxResponse = &pb.BatchPutRequest{Items: items}, &pb.BatchPutResponse{}, 15*len(items)
	default:
		return nil, errors.New("unknown idempotent command")
	}
	payload, err := proto.Marshal(canonical)
	if err != nil {
		return nil, err
	}
	fingerprint := sha256.Sum256(append(payload, byte(kind)))
	id := sha256.Sum256([]byte(key))
	idHex := hex.EncodeToString(id[:])
	if previous, ok := m.idempotency[idHex]; ok {
		if previous.Fingerprint != fingerprint {
			m.countIdempotency("key_conflict")
			s, err := status.New(codes.AlreadyExists, "idempotency key already used").WithDetails(&errdetails.ErrorInfo{Reason: "IDEMPOTENCY_KEY_REUSED", Domain: "oracache"})
			if err != nil {
				return nil, err
			}
			return nil, s.Err()
		}
		m.countIdempotency("replay")
		if err := proto.Unmarshal(previous.Response, reply); err != nil {
			return nil, err
		}
		return reply, nil
	}
	refuse := func(reason string) (proto.Message, error) {
		m.countIdempotency("capacity_refused")
		return nil, status.Error(codes.ResourceExhausted, reason)
	}
	if recordCost(maxResponse) > budget-m.idempotencyBytes {
		return refuse("idempotency registry is full")
	}
	var writes int
	for _, put := range puts {
		if put.GetKey() == "" {
			return nil, errEmptyKey
		}
		if !m.putTooLarge(put) {
			writes++
		}
	}
	var events uint64
	if deletion != nil {
		events = 1
	} else if writes != 0 && len(m.outboxPending) != 0 {
		// A put may trim one version and evict keys. Each key that existed
		// before the batch can be evicted once; later victims must have been
		// inserted in this batch. The remaining events are puts and trims.
		events = uint64(m.s.Stats().Keys) + 3*uint64(writes)
	}
	if err := m.replication.CanWriteN(events); err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			m.countIdempotency("capacity_refused")
		}
		return nil, err
	}
	if !m.s.CanAllocateRevisions(writes) {
		return refuse("store revision sequence exhausted")
	}

	if deletion != nil {
		reply, err = m.Delete(context.Background(), deletion)
	} else if kind == protectedPut {
		reply, err = m.putIdempotentItem(puts[0], expiresAt)
	} else {
		batch := &pb.BatchPutResponse{Items: make([]*pb.PutResponse, 0, len(puts))}
		for _, put := range puts {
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
	// One full logical second of padding covers the tick already being
	// measured when the original mutation applies.
	m.idempotency[idHex] = idempotencyRecord{Fingerprint: fingerprint, Expires: clock + retentionSeconds + 1, Response: encoded}
	m.idempotencyBytes += recordCost(len(encoded))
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
			m.idempotencyBytes -= recordCost(len(record.Response))
		}
	}
}

func (m *StateMachine) countIdempotency(outcome string) {
	if m.idempotencyMetrics != nil {
		m.idempotencyMetrics.WithLabelValues(outcome).Inc()
	}
}
