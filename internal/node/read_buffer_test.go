package node

import (
	"context"
	"reflect"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/ttl"
)

func TestStateMachineBuffersOnlySuccessfulReads(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)

	put, err := m.Put(ctx, &pb.PutRequest{
		Key:  "a",
		Data: []byte("value"),
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, req := range []*pb.GetRequest{
		{Key: "missing"},
		{Key: "a", Rev: put.Rev + 1},
		{Key: "a"},
	} {
		if _, err := m.Get(ctx, req); err != nil {
			t.Fatal(err)
		}
	}

	want := []ttl.ReadEvent{{Key: "a", ObservedRev: put.Rev}}
	if got := m.reads.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("buffered reads = %+v, want %+v", got, want)
	}
}

func TestGetReturnsHitWhenReadBufferIsFull(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	m.reads = ttl.NewBuffer(1)

	var firstRev uint64
	for _, key := range []string{"a", "b"} {
		put, err := m.Put(ctx, &pb.PutRequest{
			Key: key, Data: []byte("value"),
		})
		if err != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %q: %v, %v", key, put, err)
		}
		if key == "a" {
			firstRev = put.Rev
		}

		got, err := m.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_HIT {
			t.Fatalf("get %q: %v, %v", key, got, err)
		}
	}

	want := []ttl.ReadEvent{{Key: "a", ObservedRev: firstRev}}
	if got := m.reads.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("full buffer replaced an existing observation: %+v", got)
	}
}
