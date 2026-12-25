package store

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// referenceImage is the pre-tree encoder, kept as an oracle: it walks the
// entries in LRU order, sorts every live ref physically and coalesces. The
// tree-based writer must produce exactly these bytes.
func referenceImage(t *testing.T, s *Store) []byte {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var order, records bytes.Buffer
	var refs []ref
	var keys, nrec uint64
	s.order.Descend(func(it recency) bool {
		e := s.entries[it.key]
		keys++
		order.Write(binary.LittleEndian.AppendUint32(nil, uint32(len(e.key))))
		order.Write(binary.LittleEndian.AppendUint64(nil, uint64(e.expiresAt)))
		order.Write(binary.LittleEndian.AppendUint64(nil, e.latestRev))
		order.WriteString(e.key)
		for _, v := range e.versions {
			refs = append(refs, v.ref)
			nrec++
		}
		return true
	})
	slices.SortFunc(refs, func(a, b ref) int {
		return cmp.Or(cmp.Compare(a.seg.id, b.seg.id), cmp.Compare(a.off, b.off))
	})
	for _, r := range refs {
		records.Write(r.record())
	}
	h := make([]byte, imageHeader)
	copy(h, imageMagicCAS)
	binary.LittleEndian.PutUint32(h[8:], uint32(s.cfg.MaxVersions))
	binary.LittleEndian.PutUint32(h[12:], uint32(s.cfg.MaxValueBytes))
	binary.LittleEndian.PutUint64(h[16:], uint64(s.cfg.MaxBytes))
	binary.LittleEndian.PutUint64(h[24:], s.seq)
	binary.LittleEndian.PutUint64(h[32:], keys)
	binary.LittleEndian.PutUint64(h[40:], nrec)
	binary.LittleEndian.PutUint64(h[48:], uint64(records.Len()))
	binary.LittleEndian.PutUint64(h[56:], uint64(order.Len()))
	return slices.Concat(h, order.Bytes(), records.Bytes())
}

func randomOp(t *testing.T, s *Store, rng *rand.Rand, keyspace int) {
	t.Helper()
	key := fmt.Sprintf("k%d", rng.Intn(keyspace))
	switch rng.Intn(7) {
	case 0:
		s.Delete(key, 0)
	case 1:
		if vs := s.Versions(key); len(vs) > 1 {
			s.Delete(key, vs[rng.Intn(len(vs)-1)].Rev) // never the newest
		}
	case 2:
		if vs := s.Versions(key); len(vs) > 0 {
			s.Delete(key, vs[len(vs)-1].Rev)
		}
	case 3:
		s.Get(key, 0)
	case 4:
		if rng.Intn(10) == 0 {
			rev := s.Stats().Keys + 1<<30 + rng.Intn(1000)
			_ = s.ReplaceVersions(key, []Version{{Rev: uint64(rev), Data: []byte("replaced")}})
		}
	default:
		put(t, s, key, strings.Repeat("v", 5+rng.Intn(150)), nil)
	}
}

// The encoded bytes equal the oracle across random churn, eviction and
// reclamation, so the format and the physical order did not change.
func TestImageBytesMatchReferenceEncoder(t *testing.T) {
	cfg := Config{MaxVersions: 3, MaxBytes: 9000, MaxValueBytes: 200}
	s := smallStore(t, cfg)
	rng := rand.New(rand.NewSource(11))
	for i := 0; i < 3000; i++ {
		randomOp(t, s, rng, 60)
		if i%50 == 0 {
			checkInvariants(t, s)
			checkArena(t, s)
			if got, want := imageBytes(t, s.CaptureImage()), referenceImage(t, s); !bytes.Equal(got, want) {
				t.Fatalf("op %d: image differs from the reference encoding", i)
			}
		}
	}
}

// Snapshots taken during a stream of mutations stay exactly what they were at
// capture, while writers read them concurrently with the mutator. Run with -race.
func TestImageStableUnderConcurrentMutation(t *testing.T) {
	cfg := Config{MaxVersions: 3, MaxBytes: 8000, MaxValueBytes: 200}
	s := smallStore(t, cfg)
	rng := rand.New(rand.NewSource(5))
	for i := 0; i < 400; i++ {
		randomOp(t, s, rng, 50)
	}

	type snap struct {
		img  *Image
		want []byte
		dump dump
	}
	var snaps []snap
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for round := 0; round < 12; round++ {
		img := s.CaptureImage()
		sn := snap{img: img, want: referenceImage(t, s), dump: dumpOf(s)}
		snaps = append(snaps, sn)
		for w := 0; w < 3; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var buf bytes.Buffer
				if err := sn.img.WriteImage(context.Background(), &buf); err != nil {
					errs <- err
				} else if !bytes.Equal(buf.Bytes(), sn.want) {
					errs <- fmt.Errorf("concurrent image differs from its capture")
				}
			}()
		}
		for i := 0; i < 250; i++ { // mutate while the writers run
			randomOp(t, s, rng, 70)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	checkInvariants(t, s)
	checkArena(t, s)
	for i, sn := range snaps {
		got := imageBytes(t, sn.img)
		if !bytes.Equal(got, sn.want) {
			t.Fatalf("snapshot %d changed after later mutation", i)
		}
		dst := smallStore(t, cfg)
		if err := installImage(t, dst, got); err != nil {
			t.Fatal(err)
		}
		if d := dumpOf(dst); !reflect.DeepEqual(d, sn.dump) {
			t.Fatalf("snapshot %d restored differently\n got %+v\nwant %+v", i, d, sn.dump)
		}
		checkInvariants(t, dst)
		checkArena(t, dst)
	}
}

// Deleting versions does not change a key's recency: only writes and reads with
// promotion do. The order survives capture and restore, and the restored store
// evicts the same victims as the original.
func TestOrderSurvivesVersionDeleteEvictionAndRestore(t *testing.T) {
	cfg := Config{MaxVersions: 3, MaxBytes: 1000, MaxValueBytes: 100}
	s := smallStore(t, cfg)
	for _, k := range []string{"a", "b", "c", "d"} {
		put(t, s, k, strings.Repeat(k, 50), nil)
		put(t, s, k, strings.Repeat(k, 51), nil)
	}
	keys := func(st *Store) []string { return dumpOf(st).Keys }
	if got := keys(s); !reflect.DeepEqual(got, []string{"d", "c", "b", "a"}) {
		t.Fatalf("initial order %v", got)
	}
	// Remove the oldest version of "a" and the newest of "b": neither moves.
	va, vb := s.Versions("a"), s.Versions("b")
	if !s.Delete("a", va[0].Rev) || !s.Delete("b", vb[len(vb)-1].Rev) {
		t.Fatal("version delete failed")
	}
	if got := keys(s); !reflect.DeepEqual(got, []string{"d", "c", "b", "a"}) {
		t.Fatalf("order after version-only delete: %v", got)
	}
	s.Peek("b", 0) // does not promote
	if got := keys(s); !reflect.DeepEqual(got, []string{"d", "c", "b", "a"}) {
		t.Fatalf("order after Peek: %v", got)
	}
	s.Get("a", 0) // promotes
	want := dumpOf(s)
	if !reflect.DeepEqual(want.Keys, []string{"a", "d", "c", "b"}) {
		t.Fatalf("order after Get: %v", want.Keys)
	}

	img := s.CaptureImage()
	before := imageBytes(t, img)
	dst := smallStore(t, cfg)
	if err := installImage(t, dst, before); err != nil {
		t.Fatal(err)
	}
	if got := dumpOf(dst); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored order/versions differ\n got %+v\nwant %+v", got, want)
	}
	checkInvariants(t, dst)
	checkArena(t, dst)

	// Two writes push the store over budget: the least recent keys go in order
	// (b, then c), while the promoted "a" stays, in the original and in the
	// restored store alike.
	for _, st := range []*Store{s, dst} {
		put(t, st, "z", strings.Repeat("z", 100), nil)
		put(t, st, "y", strings.Repeat("y", 100), nil)
		if got := keys(st); !reflect.DeepEqual(got, []string{"y", "z", "a", "d"}) {
			t.Fatalf("order after eviction: %v", got)
		}
		checkInvariants(t, st)
		checkArena(t, st)
	}

	// Identical random operations keep both stores in lockstep.
	rng1, rng2 := rand.New(rand.NewSource(3)), rand.New(rand.NewSource(3))
	for i := 0; i < 500; i++ {
		randomOp(t, s, rng1, 12)
		randomOp(t, dst, rng2, 12)
		if i%10 == 0 && !reflect.DeepEqual(dumpOf(s), dumpOf(dst)) {
			t.Fatalf("op %d: restored store diverged from the original", i)
		}
	}
	checkInvariants(t, s)
	checkInvariants(t, dst)
	checkArena(t, s)
	checkArena(t, dst)
	if !bytes.Equal(imageBytes(t, img), before) {
		t.Fatal("the earlier image changed")
	}
}

// Capture does not depend on how many keys or versions the Store holds.
func TestCaptureImageCostIsIndependentOfKeys(t *testing.T) {
	allocs := func(keys int) float64 {
		s := newStore(t, Config{MaxVersions: 3})
		for i := 0; i < keys; i++ {
			put(t, s, fmt.Sprint(i), "value", nil)
			put(t, s, fmt.Sprint(i), "value2", nil)
		}
		return testing.AllocsPerRun(20, func() { s.CaptureImage() })
	}
	small, large := allocs(100), allocs(40000)
	if large > small+2 {
		t.Fatalf("capture allocations grow with keys: %v for 100 keys, %v for 40000", small, large)
	}
	img := newStore(t, Config{MaxVersions: 3})
	put(t, img, "k", "v", nil)
	if n := img.CaptureImage().Size(); n != int64(imageHeader+21+recordHeader+1+1) {
		t.Fatalf("size %d", n)
	}
}

// Writing an image streams ranges without collecting the records: allocation is
// bounded by the writer buffer, not by the number of versions.
func TestWriteImageDoesNotMaterializeRecords(t *testing.T) {
	s := newStore(t, Config{MaxVersions: 3, MaxBytes: 1 << 30})
	for i := 0; i < 30000; i++ {
		put(t, s, fmt.Sprint(i), "v", nil)
	}
	img := s.CaptureImage()
	n := testing.AllocsPerRun(3, func() {
		if err := img.WriteImage(context.Background(), io.Discard); err != nil {
			t.Fatal(err)
		}
	})
	if n > 100 {
		t.Fatalf("WriteImage made %v allocations for 30000 records", n)
	}
}

// Restoring over a live Store, then mutating, must not disturb an earlier image
// of the replaced state.
func TestImageSurvivesRestoreOverStore(t *testing.T) {
	cfg := Config{MaxVersions: 3, MaxBytes: 6000, MaxValueBytes: 100}
	src := smallStore(t, cfg)
	rng := rand.New(rand.NewSource(9))
	for i := 0; i < 300; i++ {
		randomOp(t, src, rng, 30)
	}
	other := smallStore(t, cfg)
	for i := 0; i < 300; i++ {
		randomOp(t, other, rng, 30)
	}
	before := imageBytes(t, src.CaptureImage())
	img := src.CaptureImage()
	if err := installImage(t, src, imageBytes(t, other.CaptureImage())); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		randomOp(t, src, rng, 30)
	}
	checkInvariants(t, src)
	checkArena(t, src)
	if !bytes.Equal(imageBytes(t, img), before) {
		t.Fatal("image changed after the Store was restored over and mutated")
	}
}
