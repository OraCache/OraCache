package store

import (
	"bytes"
	"context"
	"fmt"
	"testing"
)

func TestCheckpointRestorePreservesEverything(t *testing.T) {
	cfg := Config{MaxVersions: 2, MaxValueBytes: 100, MaxBytes: 3 * (keyOverhead + 1 + 2*(versionOverhead+100))}
	src := newStore(t, cfg)
	v := string(bytes.Repeat([]byte("x"), 100))
	for _, k := range []string{"a", "b", "c", "a", "a"} {
		put(t, src, k, v, nil)
	}
	src.Delete("b", 0) // seq keeps counting past deleted revisions

	data, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	dst := newStore(t, cfg)
	put(t, dst, "junk", "junk", nil)
	if err := dst.Restore(data); err != nil {
		t.Fatal(err)
	}
	checkInvariants(t, dst)
	again, _ := dst.Checkpoint()
	if !bytes.Equal(data, again) {
		t.Fatalf("restore is not lossless:\n%s\n%s", data, again)
	}
	if dst.Peek("junk", 0).Status != GetMiss {
		t.Fatal("restore must replace old state")
	}
	if r := put(t, dst, "b", "new", nil); r.Rev != 6 {
		t.Fatalf("revision must continue after the deleted b (seq=5): %+v", r)
	}
	put(t, src, "b", "new", nil)

	// Identical follow-up writes evict identically: the same LRU order was restored.
	for _, k := range []string{"d", "e", "f"} {
		put(t, src, k, v, nil)
		put(t, dst, k, v, nil)
	}
	a, _ := src.Checkpoint()
	b, _ := dst.Checkpoint()
	if !bytes.Equal(a, b) {
		t.Fatalf("replicas diverged:\n%s\n%s", a, b)
	}
}

func TestRestoreRejectsBadCheckpointsAndKeepsState(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 2})
	put(t, s, "k", "v", nil)
	good, _ := s.Checkpoint()
	other := newStore(t, Config{MaxVersions: 3})
	otherData, _ := other.Checkpoint()

	hdr := fmt.Sprintf(
		`"format":%d,"config":{"MaxVersions":2,"MaxBytes":%d,"MaxValueBytes":10240}`,
		checkpointFormat,
		s.Config().MaxBytes,
	)
	bad := map[string]string{
		"garbage":      "{",
		"format":       `{"format":9}`,
		"config":       string(otherData),
		"empty key":    fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"","versions":[{"rev":1}]}]}`, hdr),
		"rev over seq": fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"k","versions":[{"rev":2}]}]}`, hdr),
		"unordered":    fmt.Sprintf(`{%s,"seq":3,"keys":[{"key":"k","versions":[{"rev":3},{"rev":2}]}]}`, hdr),
		"too many":     fmt.Sprintf(`{%s,"seq":3,"keys":[{"key":"k","versions":[{"rev":1},{"rev":2},{"rev":3}]}]}`, hdr),
	}
	for name, data := range bad {
		if err := s.Restore([]byte(data)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	after, _ := s.Checkpoint()
	if !bytes.Equal(good, after) {
		t.Fatal("failed restore modified the store")
	}
}

func TestReplicationSnapshotRejectsOversizedRetainedValue(t *testing.T) {
	src := newStore(t, Config{MaxVersions: 2, MaxValueBytes: 16})
	put(t, src, "key", "large value", nil)
	snapshot, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}

	dst := newStore(t, Config{MaxVersions: 1, MaxValueBytes: 4})
	put(t, dst, "old", "data", nil)
	before, err := dst.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := dst.ImportReplicationSnapshot(snapshot); err == nil {
		t.Fatal("import accepted a retained value above the replica's limit")
	}
	after, err := dst.Checkpoint()
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("failed import changed the store: %v", err)
	}

	put(t, src, "key", "ok", nil)
	snapshot, err = src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := dst.RestoreReplica(snapshot); err == nil {
		t.Fatal("local Raft restore accepted a different store config")
	}
	if err := dst.ImportReplicationSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if got := dst.Peek("key", 0); got.Version.Rev != 2 || string(got.Version.Data) != "ok" {
		t.Fatalf("import did not keep the newest revision: %+v", got)
	}
	if dst.Peek("key", 1).Status != GetVersionNotFound || dst.Peek("old", 0).Status != GetMiss {
		t.Fatal("import retained an old version or a stale key")
	}
}

func TestFrozenCheckpointSurvivesMutationsAndRestore(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 5})
	for _, v := range []string{"one", "two", "three", "four"} {
		put(t, s, "key", v, nil)
	}
	put(t, s, "other", "old", nil)
	want, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	encode := s.CaptureCheckpoint()
	s.Delete("key", 4)
	put(t, s, "key", "changed", nil)
	s.Delete("key", 2)
	s.Get("other", 0)
	if err := s.ReplaceVersions("key", []Version{{Rev: 42, Data: []byte("replacement")}}); err != nil {
		t.Fatal(err)
	}
	s.Delete("other", 0)
	empty := newStore(t, s.Config())
	data, err := empty.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if err := encode(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got.Bytes()) {
		t.Fatal("frozen order, history or counter changed")
	}
	if err := s.Restore(got.Bytes()); err != nil {
		t.Fatal(err)
	}
	if v := s.Peek("key", 2); string(v.Version.Data) != "two" || v.LatestRev != 4 {
		t.Fatal(v)
	}
	if r := put(t, s, "key", "five", nil); r.Rev != 6 {
		t.Fatal(r)
	}
}
