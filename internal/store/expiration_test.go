package store

import (
	"errors"
	"testing"
)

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
