package shardraft

import (
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestValidateMutationIdempotencyFields(t *testing.T) {
	for _, tt := range []struct {
		name string
		req  proto.Message
		want codes.Code
	}{
		{"omitted", &pb.PutRequest{Key: "key"}, codes.OK},
		{"present empty", &pb.PutRequest{Key: "key", IdempotencyKey: new("")}, codes.InvalidArgument},
		{"maximum ID length", &pb.DeleteRequest{Key: "key", IdempotencyKey: new(strings.Repeat("x", 128))}, codes.OK},
		{"ID over byte limit", &pb.DeleteRequest{Key: "key", IdempotencyKey: new(strings.Repeat("я", 65))}, codes.InvalidArgument},
		{"empty plain batch", &pb.BatchPutRequest{}, codes.OK},
		{"empty keyed batch", &pb.BatchPutRequest{IdempotencyKey: new("batch")}, codes.InvalidArgument},
		{"ID on batch", &pb.BatchPutRequest{IdempotencyKey: new("batch"), Items: []*pb.PutRequest{{Key: "key"}}}, codes.OK},
		{"ID on item", &pb.BatchPutRequest{Items: []*pb.PutRequest{{Key: "key", IdempotencyKey: new("item")}}}, codes.InvalidArgument},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := validateRequest(tt.req); status.Code(err) != tt.want {
				t.Fatalf("validation code = %s, want %s", status.Code(err), tt.want)
			}
		})
	}
}

func TestClockChangeBeyondSkewStopsExpiry(t *testing.T) {
	elapsed := 12 * time.Second
	for _, test := range []struct {
		name   string
		offset time.Duration
		stable bool
	}{
		{"exact forward boundary", MaxClockSkew, true},
		{"exact backward boundary", -MaxClockSkew, true},
		{"forward jump", MaxClockSkew + time.Nanosecond, false},
		{"backward jump", -MaxClockSkew - time.Nanosecond, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if stable := clockOffsetWithinSkew(elapsed+test.offset, elapsed); stable != test.stable {
				t.Fatalf("offset %v: stable=%t", test.offset, stable)
			}
		})
	}
}

func TestSkewAcrossLeadersRequiresFreshClockAgreement(t *testing.T) {
	oldLeader := time.Unix(1_000, 0)
	probeTime := 10 * time.Millisecond
	for _, direction := range []time.Duration{-1, 1} {
		within := oldLeader.Add(direction * time.Second)
		if !clocksAgree(within, within.Add(probeTime), oldLeader) {
			t.Fatalf("offset %v must allow a new interval", within.Sub(oldLeader))
		}
		beyond := oldLeader.Add(direction * (MaxClockSkew + probeTime))
		if clocksAgree(beyond, beyond.Add(probeTime), oldLeader) {
			t.Fatalf("offset %v incorrectly confirms new leader's wall clock", beyond.Sub(oldLeader))
		}
	}
}
