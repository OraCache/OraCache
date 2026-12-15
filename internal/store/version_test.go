package store

import (
	"bytes"
	"math"
	"testing"
)

func putAt(t *testing.T, s *Store, key, data string, version int64, expected *uint64) PutResult {
	t.Helper()
	result, err := s.PutVersioned(key, []byte(data), expected, &version)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestStaleVersionPolicies(t *testing.T) {
	for _, test := range []struct {
		policy StaleVersionPolicy
		want   PutStatus
	}{
		{RejectStale, PutConflict},
		{KeepHistory, PutOK},
	} {
		t.Run(string(test.policy), func(t *testing.T) {
			s := newStore(t, Config{StaleVersionPolicy: test.policy})
			if result := putAt(t, s, "key", "first", 0, ptr(0)); result != (PutResult{PutOK, 1}) {
				t.Fatal(result)
			}
			if result := putAt(t, s, "key", "newest", 30, ptr(1)); result != (PutResult{PutOK, 2}) {
				t.Fatal(result)
			}
			before, _ := s.Checkpoint()
			if result := putAt(t, s, "key", "late", 20, ptr(2)); result.Status != test.want {
				t.Fatal(result)
			}
			if got := s.Peek("key", 0); got.Version.Rev != 2 || got.Version.Timestamp == nil || *got.Version.Timestamp != 30 || string(got.Version.Data) != "newest" {
				t.Fatal(got)
			}
			after, _ := s.Checkpoint()
			if bytes.Equal(before, after) != (test.want != PutOK) {
				t.Fatal("unexpected state mutation")
			}
		})
	}
}

func TestIgnoreStaleAssignsVersionRegardlessOfInput(t *testing.T) {
	s := newStore(t, Config{StaleVersionPolicy: IgnoreStale})
	seed, below, above, equal := int64(30), int64(20), int64(50), int64(33)
	if err := s.ReplaceVersionState("key", []Version{{Rev: 7, Data: []byte("seed"), Timestamp: &seed}}, &seed); err != nil {
		t.Fatal(err)
	}
	for index, version := range []*int64{&below, &above, nil, &equal} {
		expected := uint64(7 + index)
		result, err := s.PutVersioned("key", []byte("data"), &expected, version)
		if err != nil || result != (PutResult{PutOK, expected + 1}) {
			t.Fatal(result, err)
		}
		if got := s.Peek("key", 0); got.Version.Timestamp == nil || *got.Version.Timestamp != int64(31+index) || got.Version.Rev != expected+1 {
			t.Fatal(got)
		}
	}
}

func TestIgnoreStaleUsesWatermarkAndPreservesCAS(t *testing.T) {
	s := newStore(t, Config{StaleVersionPolicy: IgnoreStale})
	putAt(t, s, "key", "first", 30, ptr(0))
	if got := s.Peek("key", 0); got.Version.Timestamp == nil || *got.Version.Timestamp != 1 {
		t.Fatal(got)
	}
	if result := putAt(t, s, "key", "late", 20, ptr(0)); result != (PutResult{PutConflict, 1}) {
		t.Fatal(result)
	}
	if !s.Delete("key", 0) {
		t.Fatal("expected deletion")
	}
	if result := putAt(t, s, "key", "late", 20, ptr(0)); result != (PutResult{PutOK, 2}) {
		t.Fatal(result)
	}
	if got := s.Peek("key", 0); got.Version.Timestamp == nil || *got.Version.Timestamp != 2 {
		t.Fatal(got)
	}
	maxVersion := int64(math.MaxInt64)
	if err := s.ReplaceVersionState("key", []Version{{Rev: 2, Timestamp: &maxVersion}}, &maxVersion); err != nil {
		t.Fatal(err)
	}
	if result := putAt(t, s, "key", "overflow", 20, ptr(2)); result != (PutResult{PutConflict, 2}) {
		t.Fatal(result)
	}
}

func TestHistoryOrderingAndRevisionConditions(t *testing.T) {
	cfg := Config{StaleVersionPolicy: KeepHistory}
	s := newStore(t, cfg)
	putAt(t, s, "key", "newest", 40, ptr(0))
	putAt(t, s, "key", "older", 20, ptr(1))
	putAt(t, s, "key", "middle", 30, ptr(2))
	if result := putAt(t, s, "key", "expired", 10, ptr(3)); result != (PutResult{PutIgnored, 3}) {
		t.Fatal(result)
	}
	if result := putAt(t, s, "key", "middle", 30, ptr(3)); result != (PutResult{PutUnchanged, 3}) {
		t.Fatal(result)
	}
	if result := putAt(t, s, "key", "different", 30, nil); result != (PutResult{PutConflict, 3}) {
		t.Fatal(result)
	}
	if result := putAt(t, s, "key", "wrong CAS", 50, ptr(1)); result != (PutResult{PutConflict, 3}) {
		t.Fatal(result)
	}
	if result := putAt(t, s, "key", "replacement history", 35, ptr(3)); result != (PutResult{PutOK, 4}) {
		t.Fatal(result)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := newStore(t, cfg)
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	versions := restored.Versions("key")
	if len(versions) != 3 || versions[0].Rev != 3 || versions[1].Rev != 4 || versions[2].Rev != 1 {
		t.Fatalf("history order: %+v", versions)
	}
	if got := restored.Peek("key", 0); got.Version.Rev != 1 || got.LatestRev != 4 {
		t.Fatal(got)
	}
	if !restored.Delete("key", 1) {
		t.Fatal("could not delete the data head by internal revision")
	}
	if result := putAt(t, restored, "key", "would become head", 39, ptr(4)); result.Status != PutIgnored {
		t.Fatal(result)
	}
}

func TestRemovedVersionWatermarksSurviveCheckpoint(t *testing.T) {
	cfg := Config{MaxBytes: 490, MaxValueBytes: 150}
	s := newStore(t, cfg)
	putAt(t, s, "evicted", string(make([]byte, 150)), 40, nil)
	putAt(t, s, "deleted", string(make([]byte, 150)), 50, nil)
	if s.Peek("evicted", 0).Status != GetMiss || !s.Delete("deleted", 0) {
		t.Fatal("expected LRU eviction and deletion")
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := newStore(t, cfg)
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"evicted", "deleted"} {
		if result := putAt(t, restored, key, "late", 30, ptr(0)); result != (PutResult{PutConflict, 0}) {
			t.Fatal(key, result)
		}
	}
	if result := putAt(t, restored, "evicted", "new", 60, ptr(0)); result != (PutResult{PutOK, 3}) {
		t.Fatal(result)
	}
	if stats := restored.Stats(); stats.Bytes > cfg.MaxBytes {
		t.Fatal(stats)
	}
}

func TestLegacyCheckpointCanAcceptVersionedPut(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 3, MaxBytes: 512, MaxValueBytes: 100, StaleVersionPolicy: KeepHistory})
	legacy := []byte(`{"format":1,"config":{"MaxVersions":3,"MaxBytes":512,"MaxValueBytes":100},"seq":9,"keys":[{"key":"key","versions":[{"rev":9,"data":"b2xk"}]}]}`)
	if err := s.Restore(legacy); err != nil {
		t.Fatal(err)
	}
	if got := s.Peek("key", 0); got.Version.Rev != 9 || got.Version.Timestamp != nil || string(got.Version.Data) != "old" {
		t.Fatal(got)
	}
	if result := putAt(t, s, "key", "first versioned", -1, ptr(9)); result != (PutResult{PutOK, 10}) {
		t.Fatal(result)
	}
	if got := s.Peek("key", 0); got.Version.Rev != 10 || got.Version.Timestamp == nil || *got.Version.Timestamp != -1 {
		t.Fatal(got)
	}
}

func TestConcurrentVersionedCAS(t *testing.T) {
	s := newStore(t, Config{})
	type outcome struct {
		result PutResult
		err    error
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	for _, version := range []int64{10, 20} {
		go func(version int64) {
			<-start
			result, err := s.PutVersioned("key", []byte("data"), ptr(0), &version)
			results <- outcome{result, err}
		}(version)
	}
	close(start)
	counts := make(map[PutStatus]int)
	for range 2 {
		out := <-results
		if out.err != nil || out.result.Rev != 1 {
			t.Fatal(out)
		}
		counts[out.result.Status]++
	}
	if counts[PutOK] != 1 || counts[PutConflict] != 1 {
		t.Fatal(counts)
	}
}
