package shardraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"unicode/utf8"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	bpb "github.com/OraCache/oracache/gen/sharding/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type operation byte

const (
	opGet operation = 1 + iota
	opPut
	opDelete
	opBatchGet
	opBatchPut
	opReadOutbox
	opAckOutbox
	opReplicate
	// IDs 9–12 were used by both the snapshot and TTL implementations
	// before they were merged. Keep those IDs reserved for replay.
	legacyOp9
	legacyOp10
	legacyOp11
	legacyOp12
	opBeginResync
	opConfirmSnapshot
	opInstallSnapshot
	opProbeSnapshot
	opPutWithExpiration
	opBatchPutWithExpiration
	opTouchBatch
	opExpire
	// Appended after the existing version-1 operations; do not reuse IDs 9–12.
	opEnableIdempotency
	opExpireIdempotency
	opBucketQuery
	opBucketCommand
	opBucketGet
)

// A versioned 18-byte header precedes the unmodified protobuf request:
// version:u8, operation:u8, proposing peer:u64, sequence:u64 (big endian).
// The ID correlates a local waiter; it does NOT deduplicate client retries.
const commandHeader = 18
const maxBatch = 1000

type requestID [16]byte

func encodeCommand(op operation, id requestID, data []byte) []byte {
	out := make([]byte, commandHeader+len(data))
	copy(out[commandHeader:], data)
	putCommandHeader(out, op, id)
	return out
}

// putCommandHeader fills the reserved first commandHeader bytes of a frame whose
// body was marshalled in place, so the body is never copied behind a header.
func putCommandHeader(frame []byte, op operation, id requestID) {
	frame[0], frame[1] = 1, byte(op)
	copy(frame[2:commandHeader], id[:])
}

func decodeCommand(data []byte) (operation, requestID, []byte, error) {
	var id requestID
	if len(data) < commandHeader || data[0] != 1 {
		return 0, id, nil, fmt.Errorf("invalid command header")
	}

	op := operation(data[1])
	payload := data[commandHeader:]
	switch op {
	case legacyOp9, legacyOp10, legacyOp11, legacyOp12:
		var err error
		op, err = decodeLegacyOperation(op, payload)
		if err != nil {
			return 0, id, nil, err
		}
	case opPut, opDelete, opBatchPut, opAckOutbox, opReplicate,
		opBeginResync, opConfirmSnapshot, opInstallSnapshot,
		opPutWithExpiration, opBatchPutWithExpiration, opTouchBatch, opExpire, opEnableIdempotency, opExpireIdempotency, opBucketCommand:
	default:
		return 0, id, nil, fmt.Errorf("invalid replicated operation %d", op)
	}

	copy(id[:], data[2:commandHeader])
	if binary.BigEndian.Uint64(id[:8]) == 0 || binary.BigEndian.Uint64(id[8:]) == 0 {
		return 0, id, nil, fmt.Errorf("invalid proposal ID")
	}
	return op, id, payload, nil
}

// Each legacy TTL request has a required positive integer deadline or cutoff.
// A snapshot request at the same ID has a string region instead of the cutoff
// or a different protobuf shape. The old probe was never written to Raft.
func decodeLegacyOperation(op operation, payload []byte) (operation, error) {
	ttlOp := opPutWithExpiration + (op - legacyOp9)
	if _, err := decodeRequest(ttlOp, payload); err == nil {
		return ttlOp, nil
	}
	if op != legacyOp12 {
		snapshotOp := opBeginResync + (op - legacyOp9)
		if _, err := decodeRequest(snapshotOp, payload); err == nil {
			return snapshotOp, nil
		}
	}
	return 0, fmt.Errorf("invalid legacy replicated operation %d", op)
}

func decodeRequest(op operation, data []byte) (proto.Message, error) {
	var message proto.Message
	switch op {
	case opGet:
		message = &pb.GetRequest{}
	case opPut:
		message = &pb.PutRequest{}
	case opDelete:
		message = &pb.DeleteRequest{}
	case opBatchGet:
		message = &pb.BatchGetRequest{}
	case opBatchPut:
		message = &pb.BatchPutRequest{}
	case opReadOutbox:
		message = &rpb.ReadOutboxRequest{}
	case opAckOutbox:
		message = &rpb.AckOutboxRequest{}
	case opReplicate:
		message = &rpb.ReplicateRequest{}
	case opBeginResync:
		message = &rpb.BeginResyncRequest{}
	case opConfirmSnapshot:
		message = &rpb.ConfirmSnapshotRequest{}
	case opInstallSnapshot, opProbeSnapshot:
		message = &rpb.InstallSnapshotRequest{}
	case opPutWithExpiration:
		message = &spb.PutWithExpirationRequest{}
	case opBatchPutWithExpiration:
		message = &spb.BatchPutWithExpirationRequest{}
	case opTouchBatch:
		message = &spb.TouchBatchRequest{}
	case opExpire:
		message = &spb.ExpireRequest{}
	case opBucketQuery, opBucketGet:
		message = &bpb.Query{}
	case opBucketCommand:
		return decodeBucketCommand(data)
	default:
		return nil, fmt.Errorf("unknown operation")
	}
	if err := proto.Unmarshal(data, message); err != nil {
		return nil, err
	}
	if op == opBucketGet && message.(*bpb.Query).GetGet() == nil {
		return nil, status.Error(codes.InvalidArgument, "expected bucket Get")
	}
	return message, validateRequest(message)
}

func decodeBucketCommand(data []byte) (proto.Message, error) {
	cmd := new(bpb.Command)
	if err := proto.Unmarshal(data, cmd); err != nil {
		return nil, err
	}
	// Immutable committed entries may outlive compaction as Store segments.
	// Borrow only a dominant page, never pin a large envelope for a tiny field.
	img := cmd.GetControl().GetJournal().GetSnapshot()
	if n := len(img.GetStore()); n > 0 && n >= len(data)/2 {
		if i := bytes.Index(data, img.Store); i >= 0 {
			img.Store = data[i : i+n : i+n]
		}
	}
	return cmd, validateRequest(cmd)
}

func validateRequest(message proto.Message) error {
	bad := func() error {
		return status.Error(codes.InvalidArgument, "nonempty keys and at most 1000 batch items are required")
	}
	if message == nil || !message.ProtoReflect().IsValid() {
		return bad()
	}
	switch r := message.(type) {
	case *bpb.Query:
		if r.Request == nil {
			return status.Error(codes.InvalidArgument, "empty bucket query")
		}
	case *bpb.Command:
		if put := r.GetPut(); put != nil {
			return validateRequest(put)
		}
		if del := r.GetDelete(); del != nil {
			return validateRequest(del)
		}
		if r.Request == nil {
			return status.Error(codes.InvalidArgument, "empty bucket command")
		}
	case *rpb.ReadOutboxRequest:
	case *rpb.AckOutboxRequest:
		if r.Id == 0 {
			return bad()
		}
	case *rpb.ReplicateRequest:
		if r.SourceRegion == "" || r.TargetRegion == "" || r.StreamId == "" || r.Entry.GetId() == 0 || r.Entry.GetKey() == "" {
			return bad()
		}
		var prev uint64
		for _, v := range r.Entry.Versions {
			if v == nil || v.Rev <= prev {
				return bad()
			}
			prev = v.Rev
		}
	case *rpb.BeginResyncRequest:
		if r.TargetRegion == "" {
			return bad()
		}
	case *rpb.ConfirmSnapshotRequest:
		if r.TargetRegion == "" || r.Point.GetGeneration() == 0 {
			return bad()
		}
	case *rpb.InstallSnapshotRequest:
		if r.SourceRegion == "" || r.SourceGroupId == "" || r.TargetRegion == "" {
			return bad()
		}
		if r.Phase != rpb.SnapshotPhase_SNAPSHOT_PHASE_PROBE && (r.TargetGroupId == "" || r.Point.GetGeneration() == 0) {
			return bad()
		}
	case *pb.GetRequest:
		if r.Key == "" {
			return bad()
		}
	case *pb.PutRequest:
		if r.Key == "" {
			return bad()
		}
		return validateIdempotencyKey(r.IdempotencyKey)
	case *pb.DeleteRequest:
		if r.Key == "" {
			return bad()
		}
		return validateIdempotencyKey(r.IdempotencyKey)
	case *pb.BatchGetRequest:
		if len(r.Items) > maxBatch {
			return bad()
		}
		for _, item := range r.Items {
			if item.GetKey() == "" {
				return bad()
			}
		}
	case *pb.BatchPutRequest:
		if len(r.Items) > maxBatch {
			return bad()
		}
		if err := validateIdempotencyKey(r.IdempotencyKey); err != nil {
			return err
		}
		if r.IdempotencyKey != nil && len(r.Items) == 0 {
			return status.Error(codes.InvalidArgument, "idempotent batch requires at least one item")
		}
		for _, item := range r.Items {
			if item.GetKey() == "" {
				return bad()
			}
			if item.IdempotencyKey != nil {
				return status.Error(codes.InvalidArgument, "idempotency_key belongs on the batch request")
			}
		}
	case *spb.PutWithExpirationRequest:
		if r.ExpiresAtUnixMs <= 0 {
			return status.Error(codes.InvalidArgument, "expiration deadline must be positive")
		}
		return validateRequest(r.Request)
	case *spb.BatchPutWithExpirationRequest:
		if r.ExpiresAtUnixMs <= 0 {
			return status.Error(codes.InvalidArgument, "expiration deadline must be positive")
		}
		return validateRequest(r.Request)
	case *spb.TouchBatchRequest:
		if r.ExpiresAtUnixMs <= 0 {
			return status.Error(codes.InvalidArgument, "expiration deadline must be positive")
		}
		if len(r.Touches) == 0 || len(r.Touches) > maxBatch {
			return status.Error(codes.InvalidArgument, "touch batch must contain 1 to 1000 items")
		}
		for _, touch := range r.Touches {
			if touch == nil || touch.Key == "" || touch.ObservedRev == 0 {
				return status.Error(
					codes.InvalidArgument,
					"touch requires a nonempty key and an observed revision",
				)
			}
		}
	case *spb.ExpireRequest:
		if r.CutoffUnixMs <= 0 {
			return status.Error(codes.InvalidArgument, "expiration cutoff must be positive")
		}
		if r.Limit == 0 || r.Limit > maxBatch {
			return status.Error(codes.InvalidArgument, "expiration limit must be between 1 and 1000")
		}
	default:
		return bad()
	}
	return nil
}

func validateIdempotencyKey(key *string) error {
	if key != nil && (len(*key) == 0 || len(*key) > 128 || !utf8.ValidString(*key)) {
		return status.Error(codes.InvalidArgument, "idempotency_key must contain 1..128 UTF-8 bytes")
	}
	return nil
}

// execute is called only by the owner loop, never by transport or client goroutines.
// Returned status errors must be deterministic application outcomes. Unexpected
// backend failures stop the instance rather than silently skipping a command.
//
// borrow applies to a single Get only: when the state machine implements
// BorrowingStateMachine the payload is not copied. BatchGet always copies.
func (n *Instance) execute(message proto.Message, borrow bool) (response proto.Message, err error) {
	defer func() {
		if err == nil && (response == nil || !response.ProtoReflect().IsValid()) {
			response, err = nil, fmt.Errorf("cache returned a nil response without an error")
		}
	}()
	ctx := context.Background()
	switch r := message.(type) {
	case *bpb.Query:
		if sm, ok := n.cache.(BucketStateMachine); ok {
			return sm.ReadBucket(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "sharding is not configured")
	case *bpb.Command:
		if sm, ok := n.cache.(BucketStateMachine); ok {
			return sm.ApplyBucket(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "sharding is not configured")
	case *rpb.ReadOutboxRequest:
		if sm, ok := n.cache.(ReplicationStateMachine); ok {
			return sm.ReadOutbox(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "replication is not configured")
	case *rpb.AckOutboxRequest:
		if sm, ok := n.cache.(ReplicationStateMachine); ok {
			return sm.AckOutbox(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "replication is not configured")
	case *rpb.ReplicateRequest:
		if sm, ok := n.cache.(ReplicationStateMachine); ok {
			return sm.Replicate(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "replication is not configured")
	case *rpb.BeginResyncRequest:
		if sm, ok := n.cache.(ReplicationSnapshotStateMachine); ok {
			return sm.BeginResync(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "replication is not configured")
	case *rpb.ConfirmSnapshotRequest:
		if sm, ok := n.cache.(ReplicationSnapshotStateMachine); ok {
			return sm.ConfirmSnapshot(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "replication is not configured")
	case *rpb.InstallSnapshotRequest:
		if sm, ok := n.cache.(ReplicationSnapshotStateMachine); ok {
			return sm.InstallSnapshot(r)
		}
		return nil, status.Error(codes.FailedPrecondition, "replication is not configured")
	case *pb.GetRequest:
		if bc, ok := n.cache.(BorrowingStateMachine); ok && borrow {
			return bc.GetBorrowed(ctx, r)
		}
		return n.cache.Get(ctx, r)
	case *pb.PutRequest:
		return n.cache.Put(ctx, r)
	case *pb.DeleteRequest:
		return n.cache.Delete(ctx, r)
	case *pb.BatchGetRequest:
		out := &pb.BatchGetResponse{Items: make([]*pb.GetResponse, 0, len(r.Items))}
		for _, item := range r.Items {
			response, err := n.cache.Get(ctx, item)
			if err != nil {
				return nil, err
			}
			if response == nil {
				return nil, fmt.Errorf("cache returned a nil Get response")
			}
			out.Items = append(out.Items, response)
		}
		return out, nil
	case *pb.BatchPutRequest:
		// Validate all bucket owners in the same apply before the first Put.
		if sm, ok := n.cache.(interface {
			CheckBatch(*pb.BatchPutRequest) error
		}); ok {
			if err := sm.CheckBatch(r); err != nil {
				return nil, err
			}
		}
		// A repeated source version returns OK without allocating a revision.
		counter, counted := n.cache.(interface{ LastRevision() uint64 })
		var start uint64
		if counted {
			start = counter.LastRevision()
		}
		out := &pb.BatchPutResponse{Items: make([]*pb.PutResponse, 0, len(r.Items))}
		for _, item := range r.Items {
			response, err := n.cache.Put(ctx, item)
			if err != nil {
				if counted {
					return nil, PartialBatchError(len(out.Items), int(counter.LastRevision()-start), err)
				}
				return nil, BatchPutError(out.Items, err)
			}
			if response == nil {
				return nil, fmt.Errorf("cache returned a nil Put response")
			}
			out.Items = append(out.Items, response)
		}
		return out, nil
	case *spb.PutWithExpirationRequest:
		sm, ok := n.cache.(TTLStateMachine)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "state machine does not support TTL commands")
		}
		return sm.PutWithExpiration(r)

	case *spb.BatchPutWithExpirationRequest:
		sm, ok := n.cache.(TTLStateMachine)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "state machine does not support TTL commands")
		}
		return sm.BatchPutWithExpiration(r)

	case *spb.TouchBatchRequest:
		sm, ok := n.cache.(TTLStateMachine)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "state machine does not support TTL commands")
		}
		return sm.TouchBatch(r)

	case *spb.ExpireRequest:
		sm, ok := n.cache.(TTLStateMachine)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "state machine does not support TTL commands")
		}
		return sm.Expire(r)
	default:
		return nil, fmt.Errorf("unexpected state machine operation")
	}
}

func expectedApplicationError(err error) bool {
	if err == nil {
		return true
	}
	switch status.Code(err) {
	case codes.InvalidArgument, codes.ResourceExhausted, codes.FailedPrecondition, codes.OutOfRange, codes.AlreadyExists, codes.NotFound:
		return true
	default:
		return false
	}
}
