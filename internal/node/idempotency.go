package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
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
	var key string
	var canonical, reply proto.Message
	var kind writeKind
	var puts []*pb.PutRequest
	var deletion *pb.DeleteRequest
	var maxResponse int
	switch r := req.(type) {
	case *pb.PutIdempotentRequest:
		key, kind = r.IdempotencyKey, protectedPut
		canonical, reply = canonicalPut(r.Put), &pb.PutResponse{}
		puts, maxResponse = []*pb.PutRequest{r.Put}, 13
	case *pb.DeleteIdempotentRequest:
		key, kind = r.IdempotencyKey, protectedDelete
		deletion = &pb.DeleteRequest{Key: r.Delete.Key, Rev: r.Delete.Rev}
		canonical, reply, maxResponse = deletion, &pb.DeleteResponse{}, 2
	case *pb.BatchPutIdempotentRequest:
		key, kind, puts = r.IdempotencyKey, protectedBatchPut, r.Items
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
		if !m.putTooLarge(put) {
			writes++
		}
	}
	events := writes
	if deletion != nil {
		events = 1
	}
	// Reserve for the worst case before applying a single item. A CAS conflict
	// can only lower this reservation, including for repeated keys.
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
		reply, err = m.putIdempotentItem(puts[0])
	} else {
		batch := &pb.BatchPutResponse{Items: make([]*pb.PutResponse, 0, len(puts))}
		for _, put := range puts {
			item, putErr := m.putIdempotentItem(put)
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

func (m *StateMachine) putIdempotentItem(put *pb.PutRequest) (*pb.PutResponse, error) {
	if m.putTooLarge(put) {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}, nil
	}
	return m.Put(context.Background(), put)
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
