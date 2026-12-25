package shardraft

import (
	"bytes"
	"encoding/binary"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	bpb "github.com/OraCache/oracache/gen/sharding/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"google.golang.org/protobuf/proto"
)

func TestBucketPageBorrowsLogEntry(t *testing.T) {
	page := bytes.Repeat([]byte("arena"), 10000)
	j := &bpb.Journal{Page: 1, Pages: 1, Snapshot: &bpb.Image{Store: page}}
	cmd := &bpb.Command{Request: &bpb.Command_Control{Control: &bpb.Control{Step: bpb.Control_IMPORT, Journal: j}}}
	data, err := proto.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeRequest(opBucketCommand, data)
	if err != nil {
		t.Fatal(err)
	}
	got := decoded.(*bpb.Command).GetControl().Journal.Snapshot.Store
	if !bytes.Equal(got, page) || &got[0] != &data[bytes.Index(data, page)] || cap(got) != len(got) {
		t.Fatal("second retained page copy")
	}
}

func TestDecodeLegacySnapshotAndTTLCommands(t *testing.T) {
	point := &rpb.ResyncPoint{Generation: 1}
	put := &pb.PutRequest{Key: "key"}
	tests := []struct {
		id      operation
		want    operation
		message proto.Message
	}{
		{9, opBeginResync, &rpb.BeginResyncRequest{TargetRegion: "replica", PreviousGeneration: 1}},
		{9, opPutWithExpiration, &spb.PutWithExpirationRequest{Request: put, ExpiresAtUnixMs: 100}},
		{10, opConfirmSnapshot, &rpb.ConfirmSnapshotRequest{TargetRegion: "replica", Point: point}},
		{10, opBatchPutWithExpiration, &spb.BatchPutWithExpirationRequest{
			Request: &pb.BatchPutRequest{Items: []*pb.PutRequest{put}}, ExpiresAtUnixMs: 100,
		}},
		{11, opInstallSnapshot, &rpb.InstallSnapshotRequest{
			SourceRegion: "master", SourceGroupId: "master/0", TargetRegion: "replica", TargetGroupId: "replica/0",
			Point: point, Phase: rpb.SnapshotPhase_SNAPSHOT_PHASE_BEGIN,
		}},
		{11, opTouchBatch, &spb.TouchBatchRequest{
			Touches: []*spb.KeyTouch{{Key: "key", ObservedRev: 1}}, ExpiresAtUnixMs: 100,
		}},
		{12, opExpire, &spb.ExpireRequest{CutoffUnixMs: 100, Limit: 5}},
	}
	var id requestID
	binary.BigEndian.PutUint64(id[:8], 1)
	binary.BigEndian.PutUint64(id[8:], 1)
	for _, tt := range tests {
		payload, err := proto.Marshal(tt.message)
		if err != nil {
			t.Fatal(err)
		}
		for _, wireOp := range []operation{tt.id, tt.want} {
			got, gotID, data, err := decodeCommand(encodeCommand(wireOp, id, payload))
			if err != nil || got != tt.want || gotID != id {
				t.Fatalf("decode %T with ID %d: op=%d, id=%x, err=%v", tt.message, wireOp, got, gotID, err)
			}
			msg, err := decodeRequest(got, data)
			if err != nil || !proto.Equal(msg, tt.message) {
				t.Fatalf("decode %T payload: %v, %v", tt.message, msg, err)
			}
		}
	}
}
