package store

import "testing"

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
