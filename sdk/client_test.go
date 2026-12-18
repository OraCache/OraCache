package sdk

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type retryGateway struct {
	pb.CacheGatewayClient
	ids []string
}

func (g *retryGateway) Put(ctx context.Context, req *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	g.ids = append(g.ids, req.GetIdempotencyKey())
	if len(g.ids) == 1 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1}, nil
}

func TestPutRetriesAttemptTimeoutWithSameID(t *testing.T) {
	gateway := &retryGateway{}
	client, err := New(gateway, Options{AttemptTimeout: 20 * time.Millisecond, TotalTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	out, err := client.Put(t.Context(), &pb.PutRequest{Key: "key"}, "")
	if err != nil || out.GetRev() != 1 {
		t.Fatalf("Put = %v, %v", out, err)
	}
	if len(gateway.ids) != 2 || gateway.ids[0] == "" || gateway.ids[0] != gateway.ids[1] {
		t.Fatalf("attempt IDs = %v", gateway.ids)
	}
}

func TestRetryBudgetsAndPermanentErrors(t *testing.T) {
	for _, test := range []struct {
		name      string
		code      codes.Code
		max       int
		wantCalls int
		unknown   bool
	}{
		{"attempt limit", codes.Unavailable, 2, 2, true},
		{"disabled retries", codes.DeadlineExceeded, 1, 1, true},
		{"incompatible", codes.Unimplemented, 3, 1, false},
		{"invalid request", codes.InvalidArgument, 3, 1, false},
		{"ID conflict", codes.AlreadyExists, 3, 1, false},
		{"capacity", codes.ResourceExhausted, 3, 1, false},
		{"possible applied internal error", codes.Internal, 3, 1, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls int
			client, err := New(&scriptedGateway{put: func(context.Context, *pb.PutRequest) (*pb.PutResponse, error) {
				calls++
				return nil, status.Error(test.code, "cause")
			}}, Options{MaxAttempts: test.max})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.Put(t.Context(), &pb.PutRequest{Key: "key"}, "saved")
			if calls != test.wantCalls || status.Code(err) != test.code {
				t.Fatalf("calls=%d, err=%v", calls, err)
			}
			var unknown *OutcomeUnknownError
			if errors.As(err, &unknown) != test.unknown || (unknown != nil && unknown.Key != "saved") {
				t.Fatalf("unexpected uncertain result: %v", err)
			}
			if test.code == codes.Unimplemented {
				var incompatible *IncompatibleError
				if !errors.As(err, &incompatible) || incompatible.Key != "saved" {
					t.Fatalf("unexpected compatibility error: %v", err)
				}
			}
		})
	}
}

type scriptedGateway struct {
	pb.CacheGatewayClient
	put func(context.Context, *pb.PutRequest) (*pb.PutResponse, error)
}

func (g *scriptedGateway) Put(ctx context.Context, req *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	return g.put(ctx, req)
}

func TestCancellationStopsRetryAndKeepsAmbiguousID(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls int
	client, err := New(&scriptedGateway{put: func(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
		calls++
		cancel()
		return nil, status.FromContextError(ctx.Err()).Err()
	}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Put(ctx, &pb.PutRequest{Key: "key"}, "checkpointed")
	var uncertain *OutcomeUnknownError
	if calls != 1 || !errors.As(err, &uncertain) || uncertain.Key != "checkpointed" || status.Code(uncertain.Cause) != codes.Canceled {
		t.Fatalf("calls=%d, error=%v", calls, err)
	}
	_, err = client.Put(ctx, &pb.PutRequest{Key: "key"}, "")
	if status.Code(err) != codes.Canceled || calls != 1 || errors.As(err, &uncertain) {
		t.Fatalf("already cancelled before sending: calls=%d, err=%v", calls, err)
	}
}

func TestDomainConflictCompletesWithoutRetry(t *testing.T) {
	var calls int
	client, err := New(&scriptedGateway{put: func(context.Context, *pb.PutRequest) (*pb.PutResponse, error) {
		calls++
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT, Rev: 4}, nil
	}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.Put(t.Context(), &pb.PutRequest{Key: "key"}, "")
	if err != nil || calls != 1 || result.GetRev() != 4 || result.GetStatus() != pb.PutStatus_PUT_STATUS_CONFLICT {
		t.Fatalf("calls=%d, result=%v, error=%v", calls, result, err)
	}
}

func TestPutUsesRequestKeyAndRejectsConflictingKey(t *testing.T) {
	var calls int
	client, err := New(&scriptedGateway{put: func(_ context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
		calls++
		if req.GetIdempotencyKey() != "saved" {
			t.Errorf("sent ID %q, want saved", req.GetIdempotencyKey())
		}
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
	}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.PutRequest{Key: "key", IdempotencyKey: new("saved")}
	if _, err := client.Put(t.Context(), req, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Put(t.Context(), req, "other"); status.Code(err) != codes.InvalidArgument || calls != 1 {
		t.Fatalf("conflicting ID: calls=%d, error=%v", calls, err)
	}
}
