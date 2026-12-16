package node

import (
	"context"
	"reflect"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/ttl"
)

func TestDelayedReadReportPreservesRecreatedKeyTouch(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	put := func(deadline int64) uint64 {
		t.Helper()
		res, err := m.PutWithExpiration(&spb.PutWithExpirationRequest{
			Request:         &pb.PutRequest{Key: "key", Data: []byte("value")},
			ExpiresAtUnixMs: deadline,
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put: %v, %v", res, err)
		}
		return res.Rev
	}
	oldRev := put(10_000)
	deleted, err := m.Delete(ctx, &pb.DeleteRequest{Key: "key"})
	if err != nil || deleted.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete: %v, %v", deleted, err)
	}
	newRev := put(20_000)
	read, err := m.Get(ctx, &pb.GetRequest{Key: "key"})
	if err != nil || read.GetStatus() != pb.GetStatus_GET_STATUS_HIT || read.Rev != newRev {
		t.Fatalf("read recreated key: %v, %v", read, err)
	}
	// This is the buffer admission performed by the read report receiver.
	if !m.reads.RecordBatch([]ttl.ReadEvent{{Key: "key", ObservedRev: oldRev}}) {
		t.Fatal("buffer rejected delayed report")
	}
	touches := &spb.TouchBatchRequest{ExpiresAtUnixMs: 30_000}
	for _, event := range m.reads.Drain(ttl.MaxBatchSize) {
		touches.Touches = append(touches.Touches, &spb.KeyTouch{Key: event.Key, ObservedRev: event.ObservedRev})
	}
	if _, err := m.TouchBatch(touches); err != nil {
		t.Fatal(err)
	}
	expired, err := m.Expire(&spb.ExpireRequest{CutoffUnixMs: 20_000, Limit: 10})
	if err != nil || len(expired.GetExpiredKeys()) != 0 {
		t.Fatalf("delayed report prevented fresh TTL extension: %v, %v", expired, err)
	}
	read, err = m.Get(ctx, &pb.GetRequest{Key: "key"})
	if err != nil || read.GetStatus() != pb.GetStatus_GET_STATUS_HIT || read.Rev != newRev {
		t.Fatalf("recreated key did not survive: %v, %v", read, err)
	}
}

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
