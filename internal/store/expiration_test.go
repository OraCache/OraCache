package store

import (
	"errors"
	"slices"
	"strconv"
	"testing"
)

func BenchmarkExpireNoDueKeys(b *testing.B) {
	s, err := New(Config{})
	if err != nil {
		b.Fatal(err)
	}
	for i := range 100_000 {
		if _, err := s.PutWithExpiration(strconv.Itoa(i), nil, nil, 1000); err != nil {
			b.Fatal(err)
		}
	}
	for b.Loop() {
		if keys, err := s.Expire(999, 100); err != nil || len(keys) != 0 {
			b.Fatal(keys, err)
		}
	}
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
