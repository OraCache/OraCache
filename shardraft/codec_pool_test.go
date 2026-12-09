package shardraft_test

import (
	"runtime"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto" // registers the stock default codec
)

// marshalAllocBytes reports the average heap bytes allocated per Marshal+Free
// of msg by the codec gRPC uses by default for the "proto" content subtype.
func marshalAllocBytes(t *testing.T, msg *pb.GetResponse) uint64 {
	t.Helper()
	codec := encoding.GetCodecV2("proto")
	if codec == nil {
		t.Fatal("no CodecV2 registered for proto; grpc-go too old for pooled marshaling")
	}
	const rounds = 200
	run := func() {
		out, err := codec.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		if out.Len() != 0 && out.Len() < len(msg.Data) {
			t.Fatalf("short marshal: %d", out.Len())
		}
		out.Free()
	}
	run() // warm the pool
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < rounds; i++ {
		run()
	}
	runtime.ReadMemStats(&after)
	return (after.TotalAlloc - before.TotalAlloc) / rounds
}

// TestStockProtoCodecPoolsLargeResponses proves the unmodified grpc-go default
// codec returns large marshal buffers to a pool (so GET responses stop
// allocating their wire bytes), while small responses are not pooled.
func TestStockProtoCodecPoolsLargeResponses(t *testing.T) {
	large := &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, Data: make([]byte, 10<<10)}
	if got := marshalAllocBytes(t, large); got > 1<<10 {
		t.Fatalf("10 KiB response allocated %d B per marshal; want pooled (< 1 KiB)", got)
	}
	small := &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, Data: make([]byte, 512)}
	if got := marshalAllocBytes(t, small); got < 512 {
		t.Fatalf("512 B response allocated %d B; below the pooling threshold it should allocate its own buffer", got)
	}
}

func BenchmarkProtoCodecMarshal10KiB(b *testing.B) {
	codec := encoding.GetCodecV2("proto")
	msg := &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, Data: make([]byte, 10<<10)}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		out, err := codec.Marshal(msg)
		if err != nil {
			b.Fatal(err)
		}
		out.Free()
	}
}
