package store

import (
	"strings"
	"testing"
)

func TestTouchRetainedOlderVersionPromotesKey(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 3})
	old := put(t, s, "a", "old", nil)
	newest := put(t, s, "a", "new", nil)
	put(t, s, "b", "other", nil)

	if !s.Touch("a", old.Rev) {
		t.Fatal("touch of a retained older version was rejected")
	}
	if got := s.lru.Front().Value.(*entry).key; got != "a" {
		t.Fatalf("most recently used key = %q, want a", got)
	}

	got := s.Peek("a", newest.Rev)
	if got.Status != GetHit || string(got.Version.Data) != "new" {
		t.Fatalf("touch changed stored versions: %+v", got)
	}
	checkInvariants(t, s)
}

func TestTouchRejectsStaleReadAfterRecreation(t *testing.T) {
	s := newStore(t, Config{})
	old := put(t, s, "a", "old", nil)
	s.Delete("a", 0)
	put(t, s, "a", "new", nil)
	put(t, s, "b", "other", nil)

	before, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		key string
		rev uint64
	}{
		{key: "a", rev: old.Rev},
		{key: "a", rev: 0},
		{key: "missing", rev: old.Rev},
	} {
		if s.Touch(tc.key, tc.rev) {
			t.Fatalf("unexpected successful touch: %+v", tc)
		}
	}

	after, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("rejected touches changed store state")
	}
	checkInvariants(t, s)
}

func TestMissingVersionDoesNotPromoteKey(t *testing.T) {
	s := twoKeyStore(t)
	value := strings.Repeat("x", 100)
	put(t, s, "a", value, nil)
	put(t, s, "b", value, nil)

	if got := s.Get("a", 999); got.Status != GetVersionNotFound {
		t.Fatalf("expected missing version, got %+v", got)
	}

	put(t, s, "c", value, nil)
	if got := s.Peek("a", 0); got.Status != GetMiss {
		t.Fatalf("unsuccessful read protected a from eviction: %+v", got)
	}
	checkInvariants(t, s)
}

func TestTouchChangesEvictionVictim(t *testing.T) {
	s := twoKeyStore(t)
	value := strings.Repeat("x", 100)
	a := put(t, s, "a", value, nil)
	put(t, s, "b", value, nil)

	if !s.Touch("a", a.Rev) {
		t.Fatal("touch rejected")
	}
	put(t, s, "c", value, nil)

	if got := s.Peek("b", 0); got.Status != GetMiss {
		t.Fatalf("b must be evicted: %+v", got)
	}
	if got := s.Peek("a", a.Rev); got.Status != GetHit {
		t.Fatalf("touched key must remain: %+v", got)
	}
	checkInvariants(t, s)
}

func TestTouchWithExpirationExtendsAllVersionsAndRestores(t *testing.T) {
	s := newStore(t, Config{})

	old, err := s.PutWithExpiration("a", []byte("old"), nil, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutWithExpiration("a", []byte("new"), nil, 20_000); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutWithExpiration("b", []byte("other"), nil, 20_000); err != nil {
		t.Fatal(err)
	}

	ok, err := s.TouchWithExpiration("a", old.Rev, 30_000)
	if err != nil || !ok {
		t.Fatalf("touch: %v, %v", ok, err)
	}

	// An older deadline must not undo the extension.
	ok, err = s.TouchWithExpiration("a", old.Rev, 15_000)
	if err != nil || !ok {
		t.Fatalf("touch with older deadline: %v, %v", ok, err)
	}

	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := newStore(t, Config{})
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}

	if got := restored.entries["a"].expiresAt; got != 30_000 {
		t.Fatalf("key deadline = %d, want 30000", got)
	}
	if got := len(restored.entries["a"].versions); got != 2 {
		t.Fatalf("version count = %d, want 2", got)
	}
	if got := restored.entries["b"].expiresAt; got != 20_000 {
		t.Fatalf("unrelated key deadline = %d, want 20000", got)
	}
	if got := restored.lru.Front().Value.(*entry).key; got != "a" {
		t.Fatalf("restored most recently used key = %q, want a", got)
	}
	checkInvariants(t, restored)
}

func TestRejectedTouchWithExpirationKeepsState(t *testing.T) {
	s := newStore(t, Config{})

	old, err := s.PutWithExpiration("a", []byte("old"), nil, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	s.Delete("a", 0)

	if _, err := s.PutWithExpiration("a", []byte("new"), nil, 20_000); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutWithExpiration("b", []byte("other"), nil, 20_000); err != nil {
		t.Fatal(err)
	}

	before, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		key      string
		rev      uint64
		deadline int64
		wantErr  bool
	}{
		{key: "a", rev: old.Rev, deadline: 30_000},
		{key: "a", rev: 0, deadline: 30_000},
		{key: "missing", rev: old.Rev, deadline: 30_000},
		{key: "b", rev: 3, deadline: 0, wantErr: true},
		{key: "b", rev: 3, deadline: -1, wantErr: true},
	} {
		ok, err := s.TouchWithExpiration(tc.key, tc.rev, tc.deadline)
		if ok || (err != nil) != tc.wantErr {
			t.Fatalf("touch %+v: ok=%v, err=%v", tc, ok, err)
		}
	}

	after, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("rejected touches changed store state")
	}
}
