//go:build !race

package shardraft_test

import (
	"runtime"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc/encoding"
)

// Go's race build randomly discards sync.Pool.Put values; measure the warmed
// pool only in a normal build. The codec round trip also runs under -race.
func TestStockProtoCodecPoolsLargeResponses(t *testing.T) {
	codec := encoding.GetCodecV2("proto")
	if codec == nil {
		t.Fatal("no CodecV2 registered for proto; grpc-go too old for pooled marshaling")
	}
	const rounds = 200
	allocated := func(size int) uint64 {
		msg := &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, Data: make([]byte, size)}
		run := func() {
			out, err := codec.Marshal(msg)
			if err != nil {
				t.Fatal(err)
			}
			out.Free()
		}
		runtime.GC()
		run()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for i := 0; i < rounds; i++ {
			run()
		}
		runtime.ReadMemStats(&after)
		return (after.TotalAlloc - before.TotalAlloc) / rounds
	}
	if got := allocated(10 << 10); got >= 1<<10 {
		t.Fatalf("10 KiB response allocated %d B per marshal; want pooled (< 1 KiB)", got)
	}
	if got := allocated(512); got < 512 {
		t.Fatalf("512 B response allocated %d B; below the pooling threshold it should allocate its own buffer", got)
	}
}
