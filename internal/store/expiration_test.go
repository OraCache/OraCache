package store

import (
	"errors"
	"slices"
	"testing"
)

func TestRejectedBatchRestoresArenaAndExpirationOrder(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 1, MaxBytes: 200, MaxValueBytes: 10})
	for _, key := range []string{"a", "b"} {
		if _, err := s.PutWithExpiration(key, []byte(key), nil, 10); err != nil {
			t.Fatal(err)
		}
	}
	before, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.PutBatchPlanned([]Write{{Key: "a"}, {Key: "c"}, {Key: "a"}}, 20, func([]PutPlan, []string) error { return ErrNoSpace })
	if !errors.Is(err, ErrNoSpace) {
		t.Fatal(err)
	}
	after, err := s.Checkpoint()
	if err != nil || string(before) != string(after) {
		t.Fatalf("rollback: %s, %v", after, err)
	}
	checkArena(t, s)
	got, err := s.ExpireIf(10, 1, func(key string) bool { return key != "a" })
	if err != nil || !slices.Equal(got, []string{"b"}) {
		t.Fatal(got, err)
	}
	got, err = s.Expire(10, 1)
	if err != nil || !slices.Equal(got, []string{"a"}) {
		t.Fatal(got, err)
	}
}

func TestReplicaBatchUsesFinalDeadline(t *testing.T) {
	s := newStore(t, Config{})
	if err := s.ApplyReplicaBatch([]ReplicaChange{
		{Key: "a", Version: Version{Rev: 1}, Retained: 1, ExpiresAt: 50},
		{Key: "a", Delete: true},
		{Key: "a", Version: Version{Rev: 2}, Retained: 1, ExpiresAt: 10},
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Expire(10, 1); err != nil || !slices.Equal(got, []string{"a"}) {
		t.Fatal(got, err)
	}
	checkArena(t, s)
}

func TestExpireLRUAfterRenewalAndRestore(t *testing.T) {
	s := newStore(t, Config{})
	put := func(key string, at int64) uint64 {
		r, err := s.PutWithExpiration(key, []byte("v"), nil, at)
		if err != nil || r.Status != PutOK {
			t.Fatal(r, err)
		}
		return r.Rev
	}
	r := put("renewed", 5)
	put("oldest", 30)
	put("z", 20)
	put("a", 20)
	put("reused", 5)
	if !s.Delete("reused", 0) {
		t.Fatal("delete failed")
	}
	put("reused", 50)
	if ok, err := s.TouchWithExpiration("renewed", r, 40); err != nil || !ok {
		t.Fatal(ok, err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := newStore(t, Config{})
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	for _, st := range []*Store{s, restored} {
		check := func(at int64, limit int, want ...string) {
			got, err := st.Expire(at, limit)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("Expire(%d, %d) = %v, %v; want %v", at, limit, got, err, want)
			}
		}
		check(5, 1)
		check(30, 1, "oldest")
		check(30, 2, "z", "a")
		check(40, 1, "renewed")
		check(50, 1, "reused")
		check(60, 1)
	}
}

func TestExpireRemovesWholeKeyWithoutVersionFallback(t *testing.T) {
	s := newStore(t, Config{})

	old, err := s.PutWithExpiration("k", []byte("old"), nil, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	newest, err := s.PutWithExpiration("k", []byte("new"), nil, 20_000)
	if err != nil {
		t.Fatal(err)
	}

	// The second write extended the shared deadline.
	expired, err := s.Expire(10_000, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(expired) != 0 {
		t.Fatalf("key expired before its shared deadline: %v", expired)
	}
	if got := s.Peek("k", old.Rev); got.Status != GetHit {
		t.Fatalf("old version must remain until key expiration: %+v", got)
	}
	if got := s.Peek("k", 0); got.Version.Rev != newest.Rev {
		t.Fatalf("latest version changed: %+v", got)
	}

	expired, err = s.Expire(20_000, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(expired) != 1 || expired[0] != "k" {
		t.Fatalf("expired keys = %v, want [k]", expired)
	}

	for _, rev := range []uint64{0, old.Rev, newest.Rev} {
		if got := s.Peek("k", rev); got.Status != GetMiss {
			t.Fatalf("expired key returned data for rev %d: %+v", rev, got)
		}
	}
	if stats := s.Stats(); stats.Keys != 0 || stats.Bytes != 0 {
		t.Fatalf("expired key still consumes store budget: %+v", stats)
	}
	checkInvariants(t, s)
}

func TestExpireAdmissionRejectsWithoutChangingStore(t *testing.T) {
	s := newStore(t, Config{})

	for _, key := range []string{"a", "b"} {
		if _, err := s.PutWithExpiration(
			key, []byte("value"), nil, 10_000,
		); err != nil {
			t.Fatal(err)
		}
	}

	before, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}

	refused := errors.New("outbox is full")
	calls := 0
	keys, err := s.ExpireWithAdmission(
		10_000,
		10,
		func(keys []string) error {
			calls++
			if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
				t.Fatalf("unexpected expiration order: %v", keys)
			}
			return refused
		},
	)
	if !errors.Is(err, refused) || len(keys) != 0 || calls != 1 {
		t.Fatalf("rejected expiration: keys=%v, err=%v, calls=%d",
			keys, err, calls)
	}

	after, err := s.Checkpoint()
	if err != nil || string(before) != string(after) {
		t.Fatal("rejected expiration changed store state", err)
	}

	keys, err = s.ExpireWithAdmission(
		10_000,
		10,
		func(keys []string) error {
			if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
				t.Fatalf("retry selected different keys: %v", keys)
			}
			return nil
		},
	)
	if err != nil || len(keys) != 2 {
		t.Fatalf("accepted expiration: keys=%v, err=%v", keys, err)
	}
	if stats := s.Stats(); stats.Keys != 0 || stats.Bytes != 0 {
		t.Fatalf("expired keys remain in store: %+v", stats)
	}
	checkInvariants(t, s)
}

func TestTombstoneKeepsOriginalDeadline(t *testing.T) {
	s := newStore(t, Config{})
	p, err := s.PutWithExpiration("k", []byte("old"), nil, 1000)
	if err != nil || !s.Delete("k", p.Rev) || s.Delete("k", p.Rev) {
		t.Fatal("targeted delete", p, err)
	}
	if touched, err := s.TouchWithExpiration("k", p.Rev, 2000); err != nil || touched {
		t.Fatal("late touch", touched, err)
	}
	if keys, err := s.Expire(999, 1); err != nil || len(keys) != 0 {
		t.Fatal(keys, err)
	}
	if got := s.Get("k", 0); got.Status != GetMiss || got.LatestRev != p.Rev {
		t.Fatalf("before deadline: %+v", got)
	}
	if keys, err := s.Expire(1000, 1); err != nil || len(keys) != 1 || keys[0] != "k" || s.Peek("k", 0).LatestRev != 0 {
		t.Fatal("tombstone did not expire", keys, err)
	}
}

func TestDeadlineImageAndBucketActivation(t *testing.T) {
	cfg := Config{MaxBytes: 3 * (keyOverhead + 1 + versionOverhead + 1), MaxValueBytes: 1}
	src := newStore(t, cfg)
	put(t, src, "a", "A", nil)
	put(t, src, "b", "B", nil)
	if _, err := src.PutWithExpiration("c", []byte("C"), nil, 5); err != nil {
		t.Fatal(err)
	}
	if n := src.InitializeBootstrapExpiration(10); n != 2 {
		t.Fatalf("initialized %d keys", n)
	}
	img := src.CaptureImage()
	keep := func(k string) bool { return k != "b" }
	part, err := src.CaptureSubset(keep, src.MaxBucketCheckpointBytes())
	if err != nil {
		t.Fatal(err)
	}
	src.RemoveSubset(keep)
	checkArena(t, src)
	if got, err := src.Expire(10, 3); err != nil || !slices.Equal(got, []string{"b"}) {
		t.Fatal(got, err)
	}
	data, err := part.Bytes()
	if err != nil || int64(len(data)) != part.Size {
		t.Fatal(len(data), part.Size, err)
	}
	staged := newStore(t, cfg)
	if err := staged.Restore(data); err != nil {
		t.Fatal(err)
	}
	live := newStore(t, cfg)
	put(t, live, "x", "X", nil)
	put(t, live, "y", "Y", nil)
	borrowed := live.PeekBorrowed("x", 0).Version.Data
	if err := live.ReserveImport(staged, true); err != nil {
		t.Fatal(err)
	}
	if got := live.ImportVictims(); !slices.Equal(got, []string{"x"}) {
		t.Fatal(got)
	}
	live.ActivateImport(staged)
	staged.RemoveSubset(keep)
	if got := dumpOf(live); !slices.Equal(got.Keys, []string{"c", "a", "y"}) || got.Seq != 3 || string(borrowed) != "X" {
		t.Fatal(got, string(borrowed))
	}
	checkArena(t, live)
	if err := installImage(t, src, imageBytes(t, img)); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Store{live, src} {
		if got, err := s.Expire(10, 1); err != nil || !slices.Equal(got, []string{"a"}) {
			t.Fatalf("oldest due = %v, %v", got, err)
		}
		if got, err := s.Expire(5, 1); err != nil || !slices.Equal(got, []string{"c"}) {
			t.Fatal(got, err)
		}
		checkArena(t, s)
		checkInvariants(t, s)
	}
}

func TestExpirationAdmissionKeepsOldDeadlineAndVersions(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 1})
	if _, err := s.PutWithExpiration("k", []byte("old"), nil, 10); err != nil {
		t.Fatal(err)
	}
	_, err := s.PutPlanned(Write{Key: "k"}, 20, func(p PutPlan) error {
		evicted, trimmed, rev := p.Evicted, p.Trimmed, p.Rev
		if len(evicted) != 0 || !slices.Equal(trimmed, []uint64{1}) || rev != 2 {
			t.Fatal(evicted, trimmed, rev)
		}
		return ErrNoSpace
	})
	if !errors.Is(err, ErrNoSpace) || string(s.PeekBorrowed("k", 0).Version.Data) != "old" {
		t.Fatal(err)
	}
	if got, err := s.Expire(10, 1); err != nil || !slices.Equal(got, []string{"k"}) {
		t.Fatal(got, err)
	}
	checkArena(t, s)
}
