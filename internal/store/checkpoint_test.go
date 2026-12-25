package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/OraCache/oracache/internal/partition"
)

func bucketCheckpoint(t *testing.T, s *Store) ([]byte, error) {
	t.Helper()
	var buf bytes.Buffer
	err := s.CaptureBucketCheckpoint()(t.Context(), &buf)
	return buf.Bytes(), err
}

func TestFullStoreFitsBucketCheckpointBound(t *testing.T) {
	// 20-digit revisions, every base64 padding length, a key which would
	// expand sixfold with JSON escaping, and no free space in the Store.
	key := strings.Repeat("\x00", 4096)
	for _, n := range []int{0, 1, 2, 3, 10 << 10} {
		const versions = 100
		size := int64(keyOverhead + len(key) + versions*(versionOverhead+n))
		s := newStore(t, Config{MaxBytes: size, MaxVersions: versions, MaxValueBytes: max(1, n)})
		s.seq = math.MaxUint64 - versions
		value := strings.Repeat("x", n)
		for range versions {
			put(t, s, key, value, nil)
		}
		data, err := bucketCheckpoint(t, s)
		if err != nil || s.Stats().Bytes != size || int64(len(data)) > s.MaxBucketCheckpointBytes() {
			t.Fatalf("value %d: Store=%v, snapshot=%d, bound=%d: %v", n, s.Stats(), len(data), s.MaxBucketCheckpointBytes(), err)
		}
		if err := s.Restore(data); err != nil || s.Peek(key, 0).LatestRev != math.MaxUint64 {
			t.Fatalf("restore value %d: %v", n, err)
		}
	}
}

func TestRestoreLiteralCheckpointKeys(t *testing.T) {
	s := newStore(t, Config{MaxBytes: 1024, MaxVersions: 1, MaxValueBytes: 32})
	// A valid base64 spelling still denotes a literal key in formats 1 and 2.
	for _, format := range []int{1, 2} {
		old := fmt.Sprintf(`{"format":%d,"config":{"MaxBytes":1024,"MaxVersions":1,"MaxValueBytes":32},"seq":7,"keys":[{"key":"dGVzdA==","versions":[{"rev":7,"data":"eA=="}]}]}`, format)
		if err := s.Restore([]byte(old)); err != nil {
			t.Fatal(err)
		}
		if got := s.Peek("dGVzdA==", 0); got.LatestRev != 7 || string(got.Version.Data) != "x" {
			t.Fatalf("format %d lost legacy key: %v", format, got)
		}
	}
}

func TestCheckpointSubsetExactSize(t *testing.T) {
	s := newStore(t, Config{})
	s.seq = math.MaxUint64 - 6
	for i, key := range []string{"ascii", "кириллица", "<>&\n\t", "a\u2028b", "quote\"\\", "ascii"} {
		put(t, s, key, string(make([]byte, i)), nil)
	}
	s.InitializeBootstrapExpiration(math.MaxInt64)
	whole, err := bucketCheckpoint(t, s)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(whole, []byte(`"data":null`)) {
		t.Fatal("empty value lost its format-2 null encoding")
	}
	all := func(string) bool { return true }
	if _, err := s.CaptureSubset(all, int64(len(whole)-1)); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("over-limit image: %v", err)
	}
	image, err := s.CaptureSubset(all, int64(len(whole)))
	if err != nil || image.Size != int64(len(whole)) {
		t.Fatalf("wrong size at the exact limit: %v, %v", image, err)
	}
	if got, err := image.Bytes(); err != nil || !bytes.Equal(whole, got) {
		t.Fatalf("exact limit rejected or changed the image: %v", err)
	}
}

func TestCheckpointRestorePreservesEverything(t *testing.T) {
	cfg := Config{MaxVersions: 2, MaxValueBytes: 100, MaxBytes: 3 * (keyOverhead + 1 + 2*(versionOverhead+100))}
	src := newStore(t, cfg)
	v := string(bytes.Repeat([]byte("x"), 100))
	for _, k := range []string{"a", "b", "c", "a", "a"} {
		put(t, src, k, v, nil)
	}
	src.Delete("b", 0) // seq keeps counting past deleted revisions
	src.Delete("a", 5)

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
	if got := dst.Peek("a", 0); got.Status != GetMiss || got.LatestRev != 5 {
		t.Fatalf("restored deleted latest: %+v", got)
	}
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

func TestOversizedKeyTombstoneCheckpoint(t *testing.T) {
	s := newStore(t, Config{MaxBytes: 100, MaxValueBytes: 1})
	key := string(bytes.Repeat([]byte("k"), 101))
	rev := put(t, s, key, "x", nil).Rev
	s.Delete(key, rev)
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(data); err != nil || s.Peek(key, 0).LatestRev != rev {
		t.Fatal("restore oversized singleton", err)
	}
}

func TestTombstoneCheckpoint(t *testing.T) {
	s := newStore(t, Config{})
	p, err := s.PutWithExpiration("k", nil, nil, 1000)
	if err != nil || !s.Delete("k", p.Rev) {
		t.Fatal(p, err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	var streamed bytes.Buffer
	if err := s.WriteCheckpoint(&streamed); err != nil {
		t.Fatal(err)
	}
	if err := s.RestorePartition(data, 0, 1, 1); err == nil {
		t.Fatal("bootstrap counted a tombstone as a warm row")
	}
	for _, image := range [][]byte{data, streamed.Bytes()} {
		dst := newStore(t, s.Config())
		if err := dst.Restore(image); err != nil {
			t.Fatal(err)
		}
		if got := dst.Peek("k", 0); got.Status != GetMiss || got.LatestRev != p.Rev {
			t.Fatal(got)
		}
		if keys, err := dst.Expire(1000, 1); err != nil || len(keys) != 1 {
			t.Fatal(keys, err)
		}
	}
}

func TestRestoreLegacyLatestRev(t *testing.T) {
	s := newStore(t, Config{})
	cfg, err := json.Marshal(s.Config())
	if err != nil {
		t.Fatal(err)
	}
	for _, format := range []int{1, 2} {
		data := fmt.Sprintf(`{"format":%d,"config":%s,"seq":9,"keys":[{"key":"k","versions":[{"rev":2},{"rev":7}]}]}`, format, cfg)
		if err := s.Restore([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if got := s.Peek("k", 0); got.Status != GetHit || got.Version.Rev != 7 || got.LatestRev != 7 {
			t.Fatalf("format %d: %+v", format, got)
		}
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
		"garbage":              "{",
		"empty without CAS":    fmt.Sprintf(`{%s,"seq":2,"keys":[{"key":"k","versions":[]}]}`, hdr),
		"missing versions":     fmt.Sprintf(`{%s,"seq":2,"keys":[{"key":"k","latest_rev":2}]}`, hdr),
		"missing latest":       fmt.Sprintf(`{%s,"seq":2,"keys":[{"key":"k","versions":[{"rev":1}]}]}`, hdr),
		"latest below history": fmt.Sprintf(`{%s,"seq":2,"keys":[{"key":"k","latest_rev":1,"versions":[{"rev":2}]}]}`, hdr),
		"latest above seq":     fmt.Sprintf(`{%s,"seq":2,"keys":[{"key":"k","latest_rev":3,"versions":[{"rev":1}]}]}`, hdr),
		"format":               `{"format":9}`,
		"config":               string(otherData),
		"empty key":            fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"","latest_rev":1,"versions":[{"rev":1}]}]}`, hdr),
		"rev over seq":         fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"k","latest_rev":1,"versions":[{"rev":2}]}]}`, hdr),
		"unordered":            fmt.Sprintf(`{%s,"seq":3,"keys":[{"key":"k","latest_rev":3,"versions":[{"rev":3},{"rev":2}]}]}`, hdr),
		"too many":             fmt.Sprintf(`{%s,"seq":3,"keys":[{"key":"k","latest_rev":3,"versions":[{"rev":1},{"rev":2},{"rev":3}]}]}`, hdr),
		"invalid base64 key":   fmt.Sprintf(`{%s,"seq":1,"keys":[{"key":"!","versions":[{"rev":1}]}]}`, strings.Replace(hdr, `"format":4`, `"format":3`, 1)),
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

func TestWriteCheckpointRoundTripsThroughRestore(t *testing.T) {
	src := newStore(t, Config{})
	put(t, src, "a", "one", nil)
	put(t, src, "b", "two", nil)
	if _, err := src.PutWithExpiration("ttl", []byte("expiry"), nil, 1234); err != nil {
		t.Fatal(err)
	}
	last := put(t, src, "a", "three", nil)
	src.Delete("a", last.Rev)
	var data bytes.Buffer

	if err := src.WriteCheckpoint(&data); err != nil {
		t.Fatal(err)
	}

	dst := newStore(t, Config{})
	if err := dst.Restore(data.Bytes()); err != nil {
		t.Fatal(err)
	}
	if got := dst.Peek("a", 0); got.Status != GetMiss || got.LatestRev != last.Rev {
		t.Fatalf("restored deleted latest: %+v", got)
	}
	want, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	got, err := dst.Checkpoint()
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("checkpoint round trip failed: %v", err)
	}
}

func TestRestorePartitionRejectsForeignKeysWithoutChangingState(t *testing.T) {
	const key = "some-key"
	const partitionCount = 2
	otherPartition := (partition.Of(key, partitionCount) + 1) % partitionCount
	src := newStore(t, Config{})
	put(t, src, key, "seed", nil)
	data, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	dst := newStore(t, Config{})
	put(t, dst, "preserved", "data", nil)

	err = dst.RestorePartition(data, otherPartition, partitionCount, 1)

	if err == nil || dst.Peek("preserved", 0).Status != GetHit || dst.Peek(key, 0).Status != GetMiss {
		t.Fatalf("restore accepted a foreign key or changed existing data: %v", err)
	}
}

func TestRestorePartitionRejectsRowCountMismatch(t *testing.T) {
	dst := newStore(t, Config{})
	empty, err := dst.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}

	if err := dst.RestorePartition(empty, 0, 1, 1); err == nil {
		t.Fatal("restore accepted empty data for a nonempty partition")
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

func TestBootstrapExpirationPreservesExistingDeadlinesAndLRU(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("oldest", []byte("x"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutWithExpiration("newest", []byte("y"), nil, 2000); err != nil {
		t.Fatal(err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
	s.InitializeBootstrapExpiration(1000)
	data, err = s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	var saved checkpoint
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved.Keys) != 2 ||
		saved.Keys[0].Key != "newest" || saved.Keys[0].ExpiresAt != 2000 ||
		saved.Keys[1].Key != "oldest" || saved.Keys[1].ExpiresAt != 1000 {
		t.Fatalf("wrong LRU order or deadlines: %+v", saved.Keys)
	}
	expired, err := s.Expire(1000, 2)
	if err != nil || len(expired) != 1 || expired[0] != "oldest" {
		t.Fatalf("expired keys = %v, %v, want only oldest", expired, err)
	}
}
