package store

import (
	"slices"
	"testing"
)

func TestPeekWithRetainedRevisionsReturnsNewestFirst(t *testing.T) {
	s, err := New(Config{MaxVersions: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "a", "a"} {
		if _, err := s.Put(key, []byte("data"), nil); err != nil {
			t.Fatal(err)
		}
	}
	got := s.PeekWithRetainedRevisions("a", 1)
	if got.Status != GetVersionNotFound || !slices.Equal(got.RetainedRevs, []uint64{4, 3}) {
		t.Fatalf("got status %v and revisions %v, want version not found with [4 3]", got.Status, got.RetainedRevs)
	}
	if s.Peek("a", 0).RetainedRevs != nil {
		t.Fatal("ordinary read enumerated revisions")
	}
}
