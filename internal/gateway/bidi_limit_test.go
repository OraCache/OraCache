package gateway

import (
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestBidiPendingLimit(t *testing.T) {
	for _, tc := range []struct{ configured, want int }{{0, 256}, {1, 1}, {4096, 4096}} {
		conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		f := &Forwarder{Bidi: true, BidiPending: tc.configured}
		p := f.cacheClient(conn).(*pipeClient)
		t.Cleanup(p.cancel)
		if p.limit != tc.want {
			t.Fatalf("configured %d: limit = %d, want %d", tc.configured, p.limit, tc.want)
		}
		for i := range tc.want {
			p.pending[uint64(i+1)] = make(chan *bidi.Reply, 1)
		}
		_, err = p.Get(t.Context(), &pb.GetRequest{Key: "full"})
		if status.Code(err) != codes.ResourceExhausted || p.stream != nil || len(p.pending) != tc.want {
			t.Fatalf("full stream: got %v, pending=%d", err, len(p.pending))
		}
	}
}
