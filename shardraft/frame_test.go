package shardraft

import (
	"bytes"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestFramedProposalBytesMatchLegacyEncoding requires the in-place framing to
// produce exactly the bytes the former Marshal + encodeCommand produced, for
// every proposed operation, so Raft logs and replicas stay compatible.
func TestFramedProposalBytesMatchLegacyEncoding(t *testing.T) {
	var id requestID
	copy(id[:8], []byte{0, 0, 0, 0, 0, 0, 0, 7})
	copy(id[8:], []byte{0, 0, 0, 0, 0, 0, 1, 2})
	exp := uint64(5)
	big := bytes.Repeat([]byte{0xAB, 0, 0xFF}, 3000)
	cases := []struct {
		name string
		op   operation
		msg  proto.Message
	}{
		{"put", opPut, &pb.PutRequest{Key: "k", Data: big, ExpectedRev: &exp}},
		{"put empty value", opPut, &pb.PutRequest{Key: "k"}},
		{"delete", opDelete, &pb.DeleteRequest{Key: "k", Rev: 3}},
		{"batch put", opBatchPut, &pb.BatchPutRequest{Items: []*pb.PutRequest{{Key: "a", Data: big}, {Key: "b", Data: []byte("x")}}}},
		{"bucket", opBucketCommand, &spb.Command{Request: &spb.Command_Control{Control: &spb.Control{Step: spb.Control_IMPORT}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacy, err := proto.Marshal(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			want := encodeCommand(tc.op, id, legacy)
			frame, framed, err := frameRequest(tc.op, tc.msg, 16<<20)
			if err != nil || !framed {
				t.Fatalf("framed=%v err=%v", framed, err)
			}
			if len(frame) != commandHeader+len(legacy) || cap(frame) != len(frame) {
				t.Fatalf("frame is not exactly pre-sized: len %d cap %d body %d", len(frame), cap(frame), len(legacy))
			}
			putCommandHeader(frame, tc.op, id)
			if !bytes.Equal(frame, want) {
				t.Fatal("framed proposal differs from the legacy encoding")
			}
			gotOp, gotID, body, err := decodeCommand(frame)
			if err != nil || gotOp != tc.op || gotID != id || !bytes.Equal(body, legacy) {
				t.Fatalf("decode: %v %v %v", gotOp, gotID, err)
			}
			r := request{op: tc.op, data: frame, framed: true}
			if !bytes.Equal(r.body(), legacy) {
				t.Fatal("request.body must expose only the protobuf body")
			}
		})
	}
}

func TestReadsAreNeverFramed(t *testing.T) {
	for op, msg := range map[operation]proto.Message{
		opGet:         &pb.GetRequest{Key: "k", Rev: 2},
		opBatchGet:    &pb.BatchGetRequest{Items: []*pb.GetRequest{{Key: "a"}}},
		opBucketQuery: &spb.Query{},
	} {
		want, _ := proto.Marshal(msg)
		got, framed, err := frameRequest(op, msg, 16<<20)
		if err != nil || framed || !bytes.Equal(got, want) {
			t.Fatalf("op %d: framed=%v err=%v", op, framed, err)
		}
		r := request{op: op, data: got}
		if !bytes.Equal(r.body(), want) {
			t.Fatalf("op %d: body", op)
		}
	}
}

// TestFrameRequestKeepsCommandSizeLimit pins the exact boundary: the marshalled
// message may use MaxCommandBytes-commandHeader bytes, one more is rejected.
func TestFrameRequestKeepsCommandSizeLimit(t *testing.T) {
	const limit = 4096
	msgOf := func(n int) *pb.PutRequest { return &pb.PutRequest{Key: "k", Data: make([]byte, n)} }
	// find the data length that marshals to exactly limit-commandHeader bytes.
	n := limit - commandHeader
	for proto.Size(msgOf(n)) > limit-commandHeader {
		n--
	}
	if proto.Size(msgOf(n)) != limit-commandHeader {
		t.Skip("no exact fit")
	}
	if frame, _, err := frameRequest(opPut, msgOf(n), limit); err != nil || len(frame) != limit {
		t.Fatalf("at the limit: len %d err %v", len(frame), err)
	}
	if _, _, err := frameRequest(opPut, msgOf(n+1), limit); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("over the limit: %v", err)
	}
	// Reads are limited identically.
	get := &pb.GetRequest{Key: string(make([]byte, limit))}
	if _, _, err := frameRequest(opGet, get, limit); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized read: %v", err)
	}
}
