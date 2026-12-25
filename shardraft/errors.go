package shardraft

import (
	"fmt"
	"strconv"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NotLeaderError is returned before a request is proposed. The hint is advisory.
// A timeout or leadership loss AFTER proposing is not this error and is unsafe
// to retry automatically without application-level deduplication.
type NotLeaderError struct {
	LeaderID uint64
	Address  string
	Term     uint64
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("not leader (leader=%d, term=%d)", e.LeaderID, e.Term)
}
func (e *NotLeaderError) GRPCStatus() *status.Status {
	return raftStatus(codes.FailedPrecondition, e.Error(), "NOT_LEADER", map[string]string{
		"leader_id": strconv.FormatUint(e.LeaderID, 10), "address": e.Address, "term": strconv.FormatUint(e.Term, 10),
	})
}

// Only temporary admission failures carry RAFT_BUSY. Size limits and
// exhausted sequence numbers also use ResourceExhausted and cannot be retried.
var (
	errPendingFull     = raftStatus(codes.ResourceExhausted, "too many pending requests", "RAFT_BUSY", nil).Err()
	errProposalDropped = raftStatus(codes.ResourceExhausted, "Raft rejected proposal", "RAFT_BUSY", nil).Err()
)

// A later Put can fail even after CheckBatch, for example when it needs to
// evict a sealed key. Only successful writes make replaying the prefix unsafe.
func BatchPutError(done []*pb.PutResponse, cause error) error {
	applied := 0
	for _, item := range done {
		if item.GetStatus() == pb.PutStatus_PUT_STATUS_OK {
			applied++
		}
	}
	return PartialBatchError(len(done), applied, cause)
}

// PartialBatchError counts actual mutations, excluding exact retries.
func PartialBatchError(failed, applied int, cause error) error {
	if applied == 0 || !expectedApplicationError(cause) {
		return cause
	}
	s := status.Convert(cause)
	msg := fmt.Sprintf("BATCH_PARTIALLY_APPLIED: %d writes applied, item %d failed: %s", applied, failed, s.Message())
	return raftStatus(s.Code(), msg, "BATCH_PARTIALLY_APPLIED", map[string]string{
		"failed_index":  strconv.Itoa(failed),
		"applied_count": strconv.Itoa(applied),
		"cause":         s.Message(),
	}).Err()
}

func raftStatus(code codes.Code, message, reason string, metadata map[string]string) *status.Status {
	s := status.New(code, message)
	withDetails, err := s.WithDetails(&errdetails.ErrorInfo{
		Reason: reason, Domain: "oracache.shardraft", Metadata: metadata,
	})
	if err != nil {
		return s
	}
	return withDetails
}

func unavailable(message string) error { return status.Error(codes.Unavailable, message) }
