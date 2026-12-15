package store

import (
	"bytes"
	"fmt"
	"testing"
)

func payload(tag string, n int) []byte {
	return bytes.Repeat([]byte(tag), n/len(tag)+1)[:n]
}

func TestPublicGetAndPeekReturnOwnedBytes(t *testing.T) {
	s := newStore(t, Config{})
	put(t, s, "k", "hello", nil)
	for name, get := range map[string]func(string, uint64) GetResult{"Get": s.Get, "Peek": s.Peek} {
		r := get("k", 0)
		r.Version.Data[0] = 'X'
		if got := s.Peek("k", 0).Version.Data; string(got) != "hello" {
			t.Fatalf("%s result aliases the arena: %q", name, got)
		}
	}
}

func TestPeekBorrowedMatchesPeekAndClipsCapacity(t *testing.T) {
	s := newStore(t, Config{})
	put(t, s, "a", "first", nil)
	put(t, s, "b", "second", nil)
	for _, rev := range []uint64{0, 1, 99} {
		for _, key := range []string{"a", "b", "missing"} {
			want, got := s.Peek(key, rev), s.PeekBorrowed(key, rev)
			if want.Status != got.Status || want.LatestRev != got.LatestRev || want.Version.Rev != got.Version.Rev ||
				!bytes.Equal(want.Version.Data, got.Version.Data) {
				t.Fatalf("key %s rev %d: peek %+v borrowed %+v", key, rev, want, got)
			}
		}
	}
	a := s.PeekBorrowed("a", 0).Version.Data
	if cap(a) != len(a) {
		t.Fatalf("borrowed capacity %d exceeds length %d", cap(a), len(a))
	}
	_ = append(a, "OVERWRITE-NEIGHBOUR"...) // must reallocate, not write into the arena
	if got := s.Peek("b", 0).Version.Data; string(got) != "second" {
		t.Fatalf("append through a borrowed slice corrupted the next record: %q", got)
	}
	if got := s.Peek("a", 0).Version.Data; string(got) != "first" {
		t.Fatalf("append corrupted the record: %q", got)
	}
}

func TestPeekBorrowedDoesNotChangeEvictionOrderOrStats(t *testing.T) {
	s := twoKeyStore(t)
	v := string(payload("x", 100))
	put(t, s, "a", v, nil)
	put(t, s, "b", v, nil)
	before := s.Stats()
	s.PeekBorrowed("a", 0)
	if s.Stats() != before {
		t.Fatalf("stats changed: %+v -> %+v", before, s.Stats())
	}
	put(t, s, "c", v, nil) // evicts the LRU key; a borrowed read must not have promoted "a"
	if s.Peek("a", 0).Status != GetMiss {
		t.Fatal("PeekBorrowed promoted the key in LRU order")
	}
}

// TestBorrowedBytesSurviveStoreLifecycle holds borrowed payloads while the store
// updates, evicts, compacts and restores, and requires the bytes to stay intact.
func TestBorrowedBytesSurviveStoreLifecycle(t *testing.T) {
	const size = 900
	s := newStore(t, Config{MaxVersions: 1, MaxValueBytes: 1000, MaxBytes: 8 << 20})
	keepData := payload("keep-", size)
	if _, err := s.Put("keep", keepData, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("update", payload("old-", size), nil); err != nil {
		t.Fatal(err)
	}
	keep := s.PeekBorrowed("keep", 0).Version
	old := s.PeekBorrowed("update", 0).Version
	oldWant := append([]byte(nil), old.Data...)
	keepSeg := s.entries["keep"].versions[0].ref.seg

	// Update: the old version is dropped, its borrowed bytes must remain.
	if _, err := s.Put("update", payload("new-", size), nil); err != nil {
		t.Fatal(err)
	}
	if s.Peek("update", old.Rev).Status != GetVersionNotFound {
		t.Fatal("control: old version should be gone")
	}
	if !bytes.Equal(old.Data, oldWant) {
		t.Fatal("update changed borrowed bytes")
	}

	// Churn many overwrites: the first segment becomes mostly dead and "keep"
	// is relocated by compaction while we still hold the old location.
	for i := 0; i < 6000; i++ {
		if _, err := s.Put(fmt.Sprintf("churn-%d", i%12), payload(fmt.Sprintf("c%d-", i), size), nil); err != nil {
			t.Fatal(err)
		}
	}
	if s.entries["keep"].versions[0].ref.seg == keepSeg {
		t.Fatal("control: expected compaction to relocate the record")
	}
	if !bytes.Equal(keep.Data, keepData) || !bytes.Equal(old.Data, oldWant) {
		t.Fatal("compaction changed borrowed bytes")
	}
	checkInvariants(t, s)

	// Delete and restore replace all state.
	borrowedAfter := s.PeekBorrowed("keep", 0).Version.Data
	if !s.Delete("keep", 0) {
		t.Fatal("delete")
	}
	other := newStore(t, Config{MaxVersions: 1, MaxValueBytes: 1000, MaxBytes: 8 << 20})
	put(t, other, "other", "unrelated", nil)
	if err := installImage(t, s, imageBytes(t, other.CaptureImage())); err != nil {
		t.Fatal(err)
	}
	if s.Peek("keep", 0).Status != GetMiss {
		t.Fatal("control: restore should replace the state")
	}
	if !bytes.Equal(borrowedAfter, keepData) || !bytes.Equal(keep.Data, keepData) || !bytes.Equal(old.Data, oldWant) {
		t.Fatal("delete or restore changed borrowed bytes")
	}
}

func TestBorrowedBytesSurviveEviction(t *testing.T) {
	s := twoKeyStore(t)
	alpha := string(payload("alpha", 100))
	put(t, s, "a", alpha, nil)
	put(t, s, "b", string(payload("bravo", 100)), nil)
	a := s.PeekBorrowed("a", 0).Version.Data
	put(t, s, "c", string(payload("charlie", 100)), nil)
	if s.Peek("a", 0).Status != GetMiss {
		t.Fatal("control: a should be evicted")
	}
	if string(a) != alpha {
		t.Fatalf("eviction changed borrowed bytes: %q", a)
	}
}

func BenchmarkPeekCopyVsBorrowed(b *testing.B) {
	s, err := New(Config{})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := s.Put("k", payload("x", 4096), nil); err != nil {
		b.Fatal(err)
	}
	b.Run("Peek", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = s.Peek("k", 0)
		}
	})
	b.Run("PeekBorrowed", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = s.PeekBorrowed("k", 0)
		}
	})
}
