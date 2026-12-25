package cli

import (
	"bytes"
	"context"
	"strings"
	"sync/atomic"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type observedStderr struct {
	bytes.Buffer
	printed atomic.Bool
}

func (w *observedStderr) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("idempotency_key=")) {
		w.printed.Store(true)
	}
	return w.Buffer.Write(p)
}

func TestProtectedCLIPrintsIDBeforeFirstRPC(t *testing.T) {
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"put", "key", "value", "--idempotency-key=saved", "--expected-rev=0", "--version=0"}, "PUT_STATUS_OK"},
		{[]string{"delete", "key", "--idempotency-key=saved", "--rev=2"}, "DELETE_STATUS_DELETED"},
		{[]string{"batch-put", "--idempotency-key=saved", `{"items":[{"key":"key","data":"dmFsdWU="}]}`}, "PUT_STATUS_OK"},
		{[]string{"batch-put", `{"idempotencyKey":"saved","items":[{"key":"key","data":"dmFsdWU="}]}`}, "PUT_STATUS_OK"},
	} {
		t.Run(test.args[0], func(t *testing.T) {
			var out bytes.Buffer
			var stderr observedStderr
			serveCLI(t, grpc.UnaryInterceptor(func(_ context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
				if !stderr.printed.Load() {
					t.Error("RPC began before CLI printed the ID")
				}
				switch r := req.(type) {
				case *pb.PutRequest:
					if r.GetIdempotencyKey() != "saved" || r.ExpectedRev == nil || *r.ExpectedRev != 0 || r.Version == nil || *r.Version != 0 {
						t.Errorf("unexpected put request: %v", r)
					}
					return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1}, nil
				case *pb.DeleteRequest:
					if r.GetIdempotencyKey() != "saved" || r.Rev != 2 {
						t.Errorf("unexpected delete request: %v", r)
					}
					return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_DELETED}, nil
				case *pb.BatchPutRequest:
					if r.GetIdempotencyKey() != "saved" || len(r.Items) != 1 || string(r.Items[0].Data) != "value" {
						t.Errorf("unexpected batch request: %v", r)
					}
					return &pb.BatchPutResponse{Items: []*pb.PutResponse{{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1}}}, nil
				default:
					return nil, status.Error(codes.Unimplemented, "expected a protected RPC")
				}
			}))
			if code := Run(test.args, forbiddenReader{}, &out, &stderr); code != 0 ||
				!strings.Contains(out.String(), test.want) || strings.Contains(out.String(), "saved") ||
				!strings.Contains(stderr.String(), `idempotency_key="saved"`) {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, &out, &stderr)
			}
		})
	}
}

func TestProtectedCLIMaxAttemptsOneNeverFallsBack(t *testing.T) {
	var calls atomic.Int32
	serveCLI(t, grpc.UnaryInterceptor(func(_ context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		calls.Add(1)
		put, ok := req.(*pb.PutRequest)
		if !ok || len(put.GetIdempotencyKey()) != 32 {
			t.Errorf("expected a protected request with a generated ID, got %T", req)
		}
		return nil, status.Error(codes.Unavailable, "transport interruption")
	}))
	var out, stderr bytes.Buffer
	if code := Run([]string{"put", "--max-attempts=1", "key", "value"}, forbiddenReader{}, &out, &stderr); code == 0 ||
		calls.Load() != 1 || out.Len() != 0 || !strings.Contains(stderr.String(), "outcome unknown") {
		t.Fatalf("exit %d, calls %d, stdout %q, stderr %q", code, calls.Load(), &out, &stderr)
	}
}
