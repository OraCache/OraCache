package ttl

import (
	"fmt"
	"reflect"
	"testing"
)

func TestReadBufferCoalescesWithoutPostponingDelivery(t *testing.T) {
	b := NewBuffer(3)

	b.Record("a", 1)
	b.Record("b", 2)
	b.Record("a", 3)

	want := []ReadEvent{
		{Key: "a", ObservedRev: 3},
		{Key: "b", ObservedRev: 2},
	}
	if got := b.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("batch = %+v, want %+v", got, want)
	}
	if got := b.Drain(10); len(got) != 0 {
		t.Fatalf("drained events remained: %+v", got)
	}
}

func TestReadBufferCoalescesHighestObservedRevision(t *testing.T) {
	for _, method := range []string{"Record", "RecordBatch"} {
		t.Run(method, func(t *testing.T) {
			b := NewBuffer(1)
			for _, rev := range []uint64{10, 7, 10, 12, 8} {
				var accepted bool
				if method == "Record" {
					accepted = b.Record("key", rev)
				} else {
					accepted = b.RecordBatch([]ReadEvent{{Key: "key", ObservedRev: rev}})
				}
				if !accepted {
					t.Fatal("buffer rejected observation of an existing key")
				}
			}
			want := []ReadEvent{{Key: "key", ObservedRev: 12}}
			if got := b.Drain(1); !reflect.DeepEqual(got, want) {
				t.Fatalf("batch = %+v, want %+v", got, want)
			}
		})
	}
}

func TestReadBufferCoalescesRevisionsWithinBatch(t *testing.T) {
	b := NewBuffer(2)
	if !b.RecordBatch([]ReadEvent{
		{Key: "a", ObservedRev: 9},
		{Key: "b", ObservedRev: 3},
		{Key: "a", ObservedRev: 5},
		{Key: "b", ObservedRev: 7},
	}) {
		t.Fatal("buffer rejected batch within capacity")
	}
	want := []ReadEvent{{Key: "a", ObservedRev: 9}, {Key: "b", ObservedRev: 7}}
	if got := b.Drain(2); !reflect.DeepEqual(got, want) {
		t.Fatalf("batch = %+v, want %+v", got, want)
	}
}

func TestReadBufferHotKeyDoesNotStarve(t *testing.T) {
	for _, method := range []string{"Record", "RecordBatch"} {
		t.Run(method, func(t *testing.T) {
			b := NewBuffer(4)
			b.Record("ahead-a", 1)
			b.Record("ahead-b", 2)
			b.Record("hot", 3)
			for round := 1; round <= 2; round++ {
				if !b.Record(fmt.Sprintf("new-%d", round), uint64(round+3)) {
					t.Fatal("buffer unexpectedly full")
				}
				rev := uint64(round + 10)
				var accepted bool
				if method == "Record" {
					accepted = b.Record("hot", rev)
				} else {
					accepted = b.RecordBatch([]ReadEvent{{Key: "hot", ObservedRev: rev}})
				}
				if !accepted {
					t.Fatal("buffer rejected repeated read")
				}
				for _, event := range b.Drain(2) {
					if event.Key == "hot" {
						if event.ObservedRev != rev {
							t.Fatalf("hot revision = %d, want %d", event.ObservedRev, rev)
						}
						return
					}
				}
			}
			t.Fatal("repeated reads postponed hot beyond the initial queue")
		})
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
