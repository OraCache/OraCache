package shardraft_test

import (
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto" // registers the stock default codec
	"google.golang.org/protobuf/proto"
)

func TestStockProtoCodecRoundTripLargeResponse(t *testing.T) {
	codec := encoding.GetCodecV2("proto")
	if codec == nil {
		t.Fatal("no CodecV2 registered for proto; grpc-go too old for pooled marshaling")
	}
	want := &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, Data: make([]byte, 10<<10)}
	want.Data[0], want.Data[len(want.Data)-1] = 1, 2
	out, err := codec.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Free()
	got := &pb.GetResponse{}
	if err := codec.Unmarshal(out, got); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(want, got) {
		t.Fatal("decoded response differs from the original")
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
