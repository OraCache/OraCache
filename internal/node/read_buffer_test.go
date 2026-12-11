package node

import (
	"context"
	"reflect"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
)

func TestReadBufferCoalescesAndPreservesLastAccessOrder(t *testing.T) {
	b := newReadBuffer(3)

	b.record("a", 1)
	b.record("b", 2)
	b.record("a", 3)

	want := []readEvent{
		{Key: "b", ObservedRev: 2},
		{Key: "a", ObservedRev: 3},
	}
	if got := b.drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("batch = %+v, want %+v", got, want)
	}
	if got := b.drain(10); len(got) != 0 {
		t.Fatalf("drained events remained: %+v", got)
	}
}

func TestReadBufferBoundsCapacityAndBatchSize(t *testing.T) {
	b := newReadBuffer(2)

	b.record("a", 1)
	b.record("b", 2)
	b.record("c", 3)

	if got := b.drain(1); !reflect.DeepEqual(
		got, []readEvent{{Key: "b", ObservedRev: 2}},
	) {
		t.Fatalf("first batch: %+v", got)
	}
	if got := b.drain(1); !reflect.DeepEqual(
		got, []readEvent{{Key: "c", ObservedRev: 3}},
	) {
		t.Fatalf("second batch: %+v", got)
	}
}

func TestReadBufferDropsObservationWhenBusy(t *testing.T) {
	b := newReadBuffer(2)

	b.mu.Lock()
	accepted := b.record("a", 1)
	b.mu.Unlock()

	if accepted {
		t.Fatal("observation was accepted while the buffer was locked")
	}
	if got := b.drain(10); len(got) != 0 {
		t.Fatalf("discarded observation entered buffer: %+v", got)
	}
}

func TestStateMachineBuffersOnlySuccessfulReads(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)

	put, err := m.Put(ctx, &pb.PutRequest{Key: "a", Data: []byte("value")})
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

	want := []readEvent{{Key: "a", ObservedRev: put.Rev}}
	if got := m.reads.drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("buffered reads = %+v, want %+v", got, want)
	}
}
