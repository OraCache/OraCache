package ttl

import (
	"reflect"
	"testing"
)

func TestReadBufferCoalescesAndPreservesLastAccessOrder(t *testing.T) {
	b := NewBuffer(3)

	b.Record("a", 1)
	b.Record("b", 2)
	b.Record("a", 3)

	want := []ReadEvent{
		{Key: "b", ObservedRev: 2},
		{Key: "a", ObservedRev: 3},
	}
	if got := b.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("batch = %+v, want %+v", got, want)
	}
	if got := b.Drain(10); len(got) != 0 {
		t.Fatalf("drained events remained: %+v", got)
	}
}

func TestReadBufferBoundsCapacityAndBatchSize(t *testing.T) {
	b := NewBuffer(2)

	if !b.Record("a", 1) || !b.Record("b", 2) {
		t.Fatal("buffer rejected observations within capacity")
	}
	if b.Record("c", 3) {
		t.Fatal("full buffer accepted a new key")
	}

	if got := b.Drain(1); !reflect.DeepEqual(
		got, []ReadEvent{{Key: "a", ObservedRev: 1}},
	) {
		t.Fatalf("first batch: %+v", got)
	}

	if !b.Record("c", 3) {
		t.Fatal("buffer rejected observation after space was freed")
	}

	if got := b.Drain(1); !reflect.DeepEqual(
		got, []ReadEvent{{Key: "b", ObservedRev: 2}},
	) {
		t.Fatalf("second batch: %+v", got)
	}
	if got := b.Drain(1); !reflect.DeepEqual(
		got, []ReadEvent{{Key: "c", ObservedRev: 3}},
	) {
		t.Fatalf("third batch: %+v", got)
	}
}
