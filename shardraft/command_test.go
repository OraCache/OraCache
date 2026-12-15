package shardraft

import (
	"bytes"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

type logicalVersionCache struct{ StateMachine }

func (logicalVersionCache) UsesPutTimestamps() bool { return false }

func TestAssignPutVersionsSkipsClockForLogicalVersions(t *testing.T) {
	inst := &Instance{cache: logicalVersionCache{}}
	explicit := int64(50)
	for _, test := range []struct {
		op      operation
		message proto.Message
	}{
		{opPut, &pb.PutRequest{Key: "key"}},
		{opBatchPut, &pb.BatchPutRequest{Items: []*pb.PutRequest{{Key: "key", Version: &explicit}, {Key: "key"}}}},
	} {
		data, err := proto.Marshal(test.message)
		if err != nil {
			t.Fatal(err)
		}
		got, err := inst.assignPutVersions(test.op, data)
		if err != nil || !bytes.Equal(got, data) || inst.lastPutTimestamp != 0 {
			t.Fatalf("logical PUT was stamped: data=%x timestamp=%d err=%v", got, inst.lastPutTimestamp, err)
		}
	}
}
