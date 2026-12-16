package shardraft

import (
	"testing"

	pb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/protobuf/proto"
)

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
