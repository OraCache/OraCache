package node

import (
	"context"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestPipeStorageDeadlineAndLeaderHint(t *testing.T) {
	deadline := time.Now().Add(time.Second)
	refusal, err := status.New(codes.FailedPrecondition, "not leader").WithDetails(&errdetails.ErrorInfo{Reason: "NOT_LEADER", Domain: "oracache.shardraft"})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	p := pipeServer{intercept: func(ctx context.Context, _ any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		calls++
		if d, ok := ctx.Deadline(); !ok || !d.Equal(deadline) {
			t.Fatalf("deadline: %v", d)
		}
		if route := metadata.ValueFromIncomingContext(ctx, "oracache-route-bin"); len(route) != 1 || route[0] != "route" || info.FullMethod != pb.CacheGateway_Put_FullMethodName {
			t.Fatalf("route=%v method=%s", route, info.FullMethod)
		}
		return nil, refusal.Err()
	}}
	x := &bidi.Request{Id: 1, Put: &pb.PutRequest{Key: "x"}, Route: []byte("route")}
	if got := p.handle(t.Context(), x, time.Now().Add(-time.Second)); got.Code != int32(codes.DeadlineExceeded) || calls != 0 {
		t.Fatal("dispatched an expired write", got)
	}
	got := p.handle(t.Context(), x, deadline)
	if got.Code != int32(codes.FailedPrecondition) || len(got.Details) != 1 || !got.Details[0].MessageIs(&errdetails.ErrorInfo{}) {
		t.Fatal("lost leader hint", got)
	}
}
