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

func TestVersionedBatchReplicaAndBucket(t *testing.T) {
	cfg := Config{StaleVersionPolicy: KeepHistory}
	s := newStore(t, cfg)
	zero, late := int64(0), int64(-1)
	putAt(t, s, "deleted", "", 0, nil)
	s.Delete("deleted", 0)
	items := []Write{{Key: "k", Timestamp: &zero}, {Key: "k", Timestamp: &late}, {Key: "k", Timestamp: &zero}}
	before, _ := s.Checkpoint()
	if _, err := s.PutBatchPlanned(append(items, Write{Key: "deleted"}), 10, func([]PutPlan, []string) error { return ErrNoSpace }); err != ErrNoSpace {
		t.Fatal(err)
	}
	if after, _ := s.Checkpoint(); !bytes.Equal(before, after) {
		t.Fatal("rollback changed state")
	}
	replica := newStore(t, cfg)
	results, err := s.PutBatchPlanned(items, 10, func(plans []PutPlan, _ []string) error {
		var changes []ReplicaChange
		for _, p := range plans {
			if p.Rev != 0 {
				changes = append(changes, ReplicaChange{Key: "k", Version: Version{Rev: p.Rev, Timestamp: p.Timestamp}, Retained: uint32(p.Retained), ExpiresAt: p.ExpiresAt})
			}
		}
		return replica.ApplyReplicaBatch(changes)
	})
	if err != nil || results[2].Status != PutUnchanged {
		t.Fatal(results, err)
	}
	zero = 99
	all := func(string) bool { return true }
	pages, err := s.CapturePages(all, 1, 1024)
	if err != nil {
		t.Fatal(err)
	}
	subset, err := s.CaptureSubset(all, 1024)
	if err != nil {
		t.Fatal(err)
	}
	s.RemoveSubset(all)
	stage := newStore(t, cfg)
	for _, p := range pages {
		var buf bytes.Buffer
		if err := p.WriteImage(t.Context(), &buf); err != nil {
			t.Fatal(err)
		}
		if err := stage.AppendPage(buf.Bytes(), all); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ReserveImport(stage, true); err != nil {
		t.Fatal(err)
	}
	s.ActivateImport(stage)
	restored := newStore(t, cfg)
	data, err := subset.Bytes()
	if err != nil || int64(len(data)) != subset.Size {
		t.Fatal(len(data), subset.Size, err)
	}
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	for _, dst := range []*Store{s, restored, replica} {
		got := dst.Peek("k", 0)
		if got.Status != GetHit || got.Version.Timestamp == nil || *got.Version.Timestamp != 0 || got.LatestRev != 3 || got.Version.Rev != 2 {
			t.Fatal(got)
		}
		*got.Version.Timestamp = 42
		if dst != replica && putAt(t, dst, "deleted", "", -1, nil).Status != PutIgnored {
			t.Fatal("lost watermark")
		}
		if !dst.Delete("k", 2) || dst.Peek("k", 0).Status != GetMiss || putAt(t, dst, "k", "", 1, ptr(0)).Status != PutConflict {
			t.Fatal("deleted head bypassed CAS")
		}
	}
}
func TestVersionedArenaCaptureAndReplacement(t *testing.T) {
	cfg := Config{StaleVersionPolicy: KeepHistory}
	s := smallStore(t, cfg)
	putAt(t, s, "k", "new", 0, nil)
	putAt(t, s, "k", "old", -1, nil)
	put(t, s, "legacy", "", nil)
	putAt(t, s, "gone", "", 0, nil)
	s.Delete("gone", 0)
	frozen := s.CaptureImage()
	for n := range 100 {
		putAt(t, s, "k", string(make([]byte, 250)), int64(n+1), nil)
	}
	checkArena(t, s)
	data := imageBytes(t, frozen)
	if err := installImage(t, newStore(t, Config{}), data); err == nil {
		t.Fatal("wrong policy accepted")
	}
	dst := newStore(t, cfg)
	if err := installImage(t, dst, data); err != nil {
		t.Fatal(err)
	}
	if dst.Peek("legacy", 0).Version.Timestamp != nil {
		t.Fatal("invented a timestamp")
	}
	if _, maxVersion := dst.VersionState("gone"); maxVersion == nil || *maxVersion != 0 {
		t.Fatal("lost tombstone")
	}
	vs, watermark := dst.VersionState("k")
	if err := s.ReplaceVersionState("k", vs, watermark); err != nil {
		t.Fatal(err)
	}
	*watermark = 88
	*vs[1].Timestamp = 77
	if got := s.Peek("k", 0); got.Version.Timestamp == nil || *got.Version.Timestamp != 0 || got.LatestRev != 2 || got.Version.Rev != 1 {
		t.Fatal(got)
	}
}

func TestPutReplicatedPreservesExpiration(t *testing.T) {
	s := newStore(t, Config{})
	if _, err := s.PutWithExpiration("k", nil, nil, 1); err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	if err := s.PutReplicated("k", Version{Rev: 2, Timestamp: &zero}); err != nil {
		t.Fatal(err)
	}
	if keys, err := s.Expire(1, 1); err != nil || len(keys) != 1 {
		t.Fatal(keys, err)
	}
	if result := putAt(t, s, "k", "", -1, ptr(0)); result.Status != PutConflict {
		t.Fatal(result)
	}
	if result := putAt(t, s, "k", "", 0, ptr(0)); result.Status != PutOK {
		t.Fatalf("unchanged row after TTL: %+v", result)
	}
}

func TestRefillAfterEvictionButNotExplicitDeletion(t *testing.T) {
	cfg := Config{MaxBytes: 490, MaxValueBytes: 150}
	for _, version := range []int64{math.MinInt64, 0, 7} {
		s := newStore(t, cfg)
		data := string(make([]byte, 150))
		putAt(t, s, "cold", data, version, nil)
		putAt(t, s, "gone", data, version, nil)
		if s.Peek("cold", 0).Status != GetMiss || !s.Delete("gone", 0) {
			t.Fatal("expected LRU eviction and deletion")
		}
		dst := newStore(t, cfg)
		if err := installImage(t, dst, imageBytes(t, s.CaptureImage())); err != nil {
			t.Fatal(err)
		}
		if putAt(t, dst, "gone", data, version, ptr(0)).Status != PutConflict {
			t.Fatal("resurrected deleted data")
		}
		if putAt(t, dst, "cold", data, version, ptr(0)).Status != PutOK {
			t.Fatalf("could not refill version %d", version)
		}
	}
}

func TestDeleteAutoVersionDoesNotResurrectPreviousHead(t *testing.T) {
	s := newStore(t, Config{})
	putAt(t, s, "k", "a", 10, nil)
	p, err := s.PutVersioned("k", []byte("b"), ptr(1), nil)
	if err != nil || p.Status != PutOK || !s.Delete("k", p.Rev) {
		t.Fatal(p, err)
	}
	if got := s.Peek("k", 0); got.Status != GetMiss || got.LatestRev != p.Rev {
		t.Fatal(got)
	}
}

func TestReplicaRecreationReplacesOldWatermark(t *testing.T) {
	s := newStore(t, Config{})
	putAt(t, s, "k", "old", 10, nil)
	if !s.Delete("k", 0) {
		t.Fatal("delete")
	}
	// The writer already discarded its tombstone under memory pressure.
	if err := s.PutReplicated("k", Version{Rev: 2, Data: []byte("new"), Timestamp: new(int64(5))}); err != nil {
		t.Fatal(err)
	}
	if got := s.Peek("k", 0); got.Status != GetHit || string(got.Version.Data) != "new" {
		t.Fatal(got)
	}
}
