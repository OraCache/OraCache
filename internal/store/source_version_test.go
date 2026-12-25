package store

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestSourceVersionCASAndRefill(t *testing.T) {
	s := newStore(t, Config{})
	w := Write{Key: "k", Data: []byte("a"), Version: new(int64)}
	check := func(w Write, want PutStatus, rev uint64) {
		t.Helper()
		got, err := s.PutPlanned(w, 10, nil)
		if err != nil || got.Status != want || got.Rev != rev {
			t.Fatalf("got %+v, %v; want status %v rev %d", got, err, want, rev)
		}
	}
	check(w, PutOK, 1)
	check(w, PutOK, 1)
	check(Write{Key: "k", Version: w.Version}, PutConflict, 1)
	check(Write{Key: "k", Version: new(int64(-1))}, PutConflict, 1)
	check(Write{Key: "k", Version: new(int64(1)), ExpectedRev: ptr(0)}, PutConflict, 1)
	refused := errors.New("outbox full")
	if _, err := s.PutBatchPlanned([]Write{w, {Key: "k", Version: new(int64(2))}}, 20,
		func([]PutPlan, []string) error { return refused }); !errors.Is(err, refused) {
		t.Fatal(err)
	}
	check(w, PutOK, 1)
	if gone, err := s.Expire(10, 1); err != nil || len(gone) != 1 {
		t.Fatal(gone, err)
	}
	w.ExpectedRev = ptr(0)
	check(w, PutOK, 2)
	check(Write{Key: "k"}, PutOK, 3)
	if got := s.Peek("k", 0); got.Version.SourceVersion != nil || got.LatestRev != 3 {
		t.Fatal(got)
	}
}

func TestSourceVersionSurvivesReclaimAndSnapshots(t *testing.T) {
	s := smallStore(t, Config{MaxVersions: 2})
	for i := range 50 {
		w := Write{Key: "k", Data: make([]byte, 120), Version: new(int64(i))}
		if got, err := s.PutPlanned(w, 0, nil); err != nil || got.Status != PutOK {
			t.Fatal(got, err)
		}
		if i == 0 {
			put(t, s, "legacy", "plain", nil)
		}
	}
	if _, err := s.PutPlanned(Write{Key: "min", Version: new(int64(math.MinInt64))}, 0, nil); err != nil {
		t.Fatal(err)
	}
	checkArena(t, s)
	before := dumpOf(s)
	checkpoint, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	image := imageBytes(t, s.CaptureImage())
	if !bytes.HasPrefix(checkpoint, []byte(`{"format":6,`)) || string(image[:8]) != "ORACARN5" {
		t.Fatal("older readers must reject snapshots with source versions")
	}
	if s.Restore(bytes.Replace(checkpoint, []byte(`"format":6`), []byte(`"format":4`), 1)) == nil ||
		installImage(t, s, bytes.Replace(image, []byte("ORACARN5"), []byte("ORACARN3"), 1)) == nil {
		t.Fatal("legacy headers must not accept extended records")
	}
	subset, err := s.CaptureSubset(func(string) bool { return true }, s.MaxBucketCheckpointBytes())
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := subset.Bytes()
	if err != nil || int64(len(bucket)) != subset.Size || !bytes.HasPrefix(bucket, []byte(`{"format":7,`)) {
		t.Fatal("invalid bucket checkpoint", err)
	}
	for _, data := range [][]byte{checkpoint, image, bucket} {
		dst := newStore(t, s.Config())
		if data[0] == '{' {
			err = dst.Restore(data)
		} else {
			err = installImage(t, dst, data)
		}
		if err != nil || !reflect.DeepEqual(before, dumpOf(dst)) || s.Stats() != dst.Stats() {
			t.Fatalf("restore: %v, stats: %+v vs %+v", err, s.Stats(), dst.Stats())
		}
	}
}
