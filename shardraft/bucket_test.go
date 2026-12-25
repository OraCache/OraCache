package shardraft

import (
	"testing"

	pb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestFullPendingQueueReportsRaftBusy(t *testing.T) {
	for _, tc := range []struct {
		name        string
		limit, want int
	}{
		{"default", 0, 256},
		{"configured", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := (Config{RegionID: "a", GroupID: "a/0/1", PeerID: 1, Peers: []Peer{{ID: 1}}, MaxPending: tc.limit}).normalized()
			if err != nil || cfg.MaxPending != tc.want {
				t.Fatalf("MaxPending = %d, want %d: %v", cfg.MaxPending, tc.want, err)
			}
			n := &Instance{cfg: cfg, pending: make(map[requestID]*pendingRequest)}
			for i := 0; i < tc.want; i++ {
				n.pending[requestID{byte(i)}] = &pendingRequest{}
			}
			reply := make(chan result, 1)
			n.accept(request{ctx: t.Context(), op: opBucketCommand, reply: reply})
			s := status.Convert((<-reply).err)
			if s.Code() != codes.ResourceExhausted || len(s.Details()) != 1 {
				t.Fatalf("unexpected rejection: %v", s)
			}
			if info, ok := s.Details()[0].(*errdetails.ErrorInfo); !ok || info.Domain != "oracache.shardraft" || info.Reason != "RAFT_BUSY" {
				t.Fatalf("missing Raft overload reason: %v", s.Details())
			}
		})
	}
}

func TestBucketCommandSizeMatchesRaftEncoding(t *testing.T) {
	cmd := &pb.Command{Request: &pb.Command_Control{Control: &pb.Control{
		Step:     pb.Control_IMPORT,
		Transfer: &pb.Transfer{Id: 123, Bucket: 42},
		Journal:  &pb.Journal{Position: 128, Sealed: true},
	}}}
	payload, err := proto.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	encoded := encodeCommand(opBucketCommand, requestID{7: 1, 15: 1}, payload)
	if got := BucketCommandSize(cmd); got != len(encoded) {
		t.Fatalf("estimated %d bytes, encoded %d", got, len(encoded))
	}
}
