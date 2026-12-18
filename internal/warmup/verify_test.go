package warmup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestVerifyBatchGroupsByPartitionAndBoundsPayload(t *testing.T) {
	t.Parallel()
	const rows = 220
	const partitions = 2
	value := bytes.Repeat([]byte("x"), store.DefaultMaxValueBytes)
	var input bytes.Buffer
	encoder := json.NewEncoder(&input)
	for i := range rows {
		if err := encoder.Encode(record{Key: fmt.Sprintf("key-%d", i), Data: value}); err != nil {
			t.Fatal(err)
		}
	}
	seen := make(map[string]bool)
	client := verifyBatchTestClient(func(_ context.Context, req *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
		if len(req.Items)*len(value) > maxBatchBytes {
			t.Fatalf("verification batch exceeds the payload limit: %d rows", len(req.Items))
		}
		wantPartition := partition.Of(req.Items[0].Key, partitions)
		out := &pb.BatchGetResponse{}
		for _, item := range req.Items {
			if seen[item.Key] || partition.Of(item.Key, partitions) != wantPartition || item.Rev != 0 || !item.GetHints().GetLocalOnly() {
				t.Fatalf("expected a unique, latest, local-only row in Partition %d, got %v", wantPartition, item)
			}
			seen[item.Key] = true
			out.Items = append(out.Items, &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, LatestRev: 1, Data: value})
		}
		return out, nil
	})
	if err := VerifyBatch(t.Context(), &input, client, BatchOptions{Partitions: partitions, Rows: 1000}); err != nil {
		t.Fatalf("verify dump: %v", err)
	}
	if len(seen) != rows {
		t.Fatalf("verified %d rows, want %d", len(seen), rows)
	}
}

func TestVerifyBatchWaitsForUnavailableGatewayAndMissingReplication(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	calls := 0
	client := verifyBatchTestClient(func(ctx context.Context, _ *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("BatchGet should have a deadline")
		}
		calls++
		switch calls {
		case 1:
			return nil, status.Error(codes.Unavailable, "no ready route")
		case 2:
			return &pb.BatchGetResponse{Items: []*pb.GetResponse{{Status: pb.GetStatus_GET_STATUS_MISS}}}, nil
		default:
			return &pb.BatchGetResponse{Items: []*pb.GetResponse{{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, LatestRev: 1, Data: []byte("a")}}}, nil
		}
	})
	if err := VerifyBatch(ctx, verifyBatchInput(), client, BatchOptions{Partitions: 1, Rows: 1}); err != nil {
		t.Fatalf("verify after replication: %v", err)
	}
	if calls != 3 {
		t.Fatalf("BatchGet calls = %d, want temporary failure, miss and hit", calls)
	}
}

func TestVerifyBatchStopsOnPermanentErrorOrMismatchingValue(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		result *pb.GetResponse
		rpcErr error
	}{
		{name: "different bytes", result: &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, LatestRev: 1, Data: []byte("d")}},
		{name: "earlier revision", result: &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, LatestRev: 2, Data: []byte("a")}},
		{name: "missing response item"},
		{name: "invalid request", rpcErr: status.Error(codes.InvalidArgument, "wrong partition count")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := verifyBatchTestClient(func(context.Context, *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
				calls++
				if calls > 1 {
					t.Fatal("permanent verification failure was retried")
				}
				if tc.rpcErr != nil {
					return nil, tc.rpcErr
				}
				out := &pb.BatchGetResponse{}
				if tc.result != nil {
					out.Items = append(out.Items, tc.result)
				}
				return out, nil
			})
			if err := VerifyBatch(t.Context(), verifyBatchInput(), client, BatchOptions{Partitions: 1, Rows: 1}); err == nil {
				t.Fatal("expected verification to fail")
			}
		})
	}
}

func TestVerifyBatchStopsWaitingWhenContextIsCancelled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	client := verifyBatchTestClient(func(context.Context, *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
		calls++
		cancel()
		return &pb.BatchGetResponse{Items: []*pb.GetResponse{{Status: pb.GetStatus_GET_STATUS_MISS}}}, nil
	})
	err := VerifyBatch(ctx, verifyBatchInput(), client, BatchOptions{Partitions: 1, Rows: 1})
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("after cancelling verification got err=%v and %d reads, want context cancellation after one read", err, calls)
	}
}

type verifyBatchTestClient func(context.Context, *pb.BatchGetRequest) (*pb.BatchGetResponse, error)

func (c verifyBatchTestClient) BatchGet(ctx context.Context, req *pb.BatchGetRequest, _ ...grpc.CallOption) (*pb.BatchGetResponse, error) {
	return c(ctx, req)
}

func verifyBatchInput() *strings.Reader {
	return strings.NewReader("{\"key\":\"only-key\",\"data\":\"YQ==\"}\n")
}
