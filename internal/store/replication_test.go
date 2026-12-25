package store

import (
	"bytes"
	"errors"
	"testing"
)

func TestApplyReplicaBatchUsesFinalFootprint(t *testing.T) {
	s, err := New(Config{MaxBytes: 360, MaxValueBytes: 128})
	if err != nil {
		t.Fatal(err)
	}
	put := func(key string, rev uint64, size int) ReplicaChange {
		return ReplicaChange{Key: key, Version: Version{Rev: rev, Data: make([]byte, size)}, Retained: 1}
	}
	if err := s.ApplyReplicaBatch([]ReplicaChange{put("other", 2, 128)}); err != nil {
		t.Fatal(err)
	}
	before, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	// No partial writes or implicit eviction of an unrelated key on failure.
	for _, tc := range []struct {
		changes []ReplicaChange
		space   bool
	}{
		{[]ReplicaChange{put("x", 3, 10), put("y", 4, 128)}, true},
		{[]ReplicaChange{{Key: "other", Delete: true}, put("x", 3, 10), {Key: "missing", Delete: true}}, false},
	} {
		if err := s.ApplyReplicaBatch(tc.changes); err == nil || errors.Is(err, ErrNoSpace) != tc.space {
			t.Fatalf("unexpected error: %v", err)
		}
		if after, err := s.Checkpoint(); err != nil || !bytes.Equal(before, after) {
			t.Fatal("failed batch changed Store", err)
		}
	}
	if err := s.ApplyReplicaBatch([]ReplicaChange{
		put("x", 1, 128), {Key: "x", Delete: true}, put("x", 3, 10),
	}); err != nil {
		t.Fatal(err)
	}
	if s.Peek("x", 0).LatestRev != 3 || s.Peek("other", 0).LatestRev != 2 || s.Stats().Bytes > s.Config().MaxBytes {
		t.Fatal("replica did not preserve the final state")
	}
}

func TestApplyReplicaBatchPreservesRevisions(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	batch := []ReplicaChange{
		{Key: "k", Version: Version{Rev: 12, Data: []byte("one")}, Retained: 1},
		{Key: "k", Version: Version{Rev: 40, Data: []byte("two")}, Retained: 2},
	}
	if err := s.ApplyReplicaBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyReplicaBatch(batch[:1]); err == nil {
		t.Fatal("accepted unordered versions")
	}
	if got := s.Peek("k", 12); got.LatestRev != 40 || string(got.Version.Data) != "one" {
		t.Fatal(got)
	}
	batch[0].Version.Data[0] = 'x'
	if string(s.Peek("k", 12).Version.Data) != "one" {
		t.Fatal("shared bytes")
	}
	if err := s.ApplyReplicaBatch([]ReplicaChange{{Key: "k", Delete: true}}); err != nil {
		t.Fatal(err)
	}
	if s.Peek("k", 0).Status != GetMiss {
		t.Fatal("key not deleted")
	}
	next, err := s.Put("k", []byte("new"), nil)
	if err != nil || next.Rev != 41 {
		t.Fatal("imported revision sequence not retained", next, err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedDeleteLatest(t *testing.T) {
	s := newStore(t, Config{})
	for _, rev := range []uint64{12, 40} {
		if err := s.PutReplicated("k", Version{Rev: rev}); err != nil {
			t.Fatal(err)
		}
	}
	s.Delete("k", 40)
	if got := s.Peek("k", 0); got.Status != GetMiss || got.LatestRev != 40 {
		t.Fatalf("replicated delete: %+v", got)
	}
	if err := s.PutReplicated("k", Version{Rev: 42}); err != nil {
		t.Fatal(err)
	}
	if got := s.Peek("k", 0); got.Status != GetHit || got.Version.Rev != 42 || got.LatestRev != 42 {
		t.Fatalf("replicated refill: %+v", got)
	}
}

func TestReplaceVersionsPreservesRevisionsAndRejectsInvalidState(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ReplaceVersions("k", []Version{{Rev: 12, Data: []byte("one")}, {Rev: 40, Data: []byte("two")}}); err != nil {
		t.Fatal(err)
	}
	if err := s.ReplaceVersions("k", []Version{{Rev: 5}, {Rev: 4}}); err == nil {
		t.Fatal("accepted unordered versions")
	}
	if got := s.Peek("k", 12); got.LatestRev != 40 || string(got.Version.Data) != "one" {
		t.Fatal(got)
	}
	versions := s.Versions("k")
	versions[0].Data[0] = 'x'
	if string(s.Peek("k", 12).Version.Data) != "one" {
		t.Fatal("shared bytes")
	}
	if err := s.ReplaceVersions("k", nil); err != nil {
		t.Fatal(err)
	}
	if s.Peek("k", 0).Status != GetMiss {
		t.Fatal("key not deleted")
	}
	next, err := s.Put("k", []byte("new"), nil)
	if err != nil || next.Rev != 41 {
		t.Fatal("imported revision sequence not retained", next, err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
}

func TestReplicaRecreationClearsDeadline(t *testing.T) {
	s := newStore(t, Config{})
	if _, err := s.PutWithExpiration("old", []byte("old"), nil, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyReplicaBatch([]ReplicaChange{
		{Key: "old", Delete: true, Version: Version{Rev: 1}},
		{Key: "other", Version: Version{Rev: 2}, Retained: 1},
		{Key: "old", Version: Version{Rev: 3, Data: []byte("new")}, Retained: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Expire(1, 1); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	if got := dumpOf(s); got.Keys[0] != "old" || string(got.Vers["old"][0].Data) != "new" {
		t.Fatal(got)
	}
	checkArena(t, s)

}
