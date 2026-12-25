package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"weak"
)

// smallStore forces many tiny segments so reclamation and coalescing run.
func smallStore(t *testing.T, cfg Config) *Store {
	t.Helper()
	s := newStore(t, cfg)
	s.arena.segSize = 1024
	return s
}

type dump struct {
	Seq  uint64
	Keys []string
	Vers map[string][]Version
}

func dumpOf(s *Store) dump {
	s.mu.Lock()
	var keys []string
	s.order.Descend(func(it recency) bool {
		keys = append(keys, it.key)
		return true
	})
	seq := s.seq
	s.mu.Unlock()
	d := dump{Seq: seq, Keys: keys, Vers: map[string][]Version{}}
	for _, k := range keys {
		d.Vers[k] = s.Versions(k)
	}
	return d
}

func imageBytes(t *testing.T, img *Image) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := img.WriteImage(context.Background(), &buf); err != nil {
		t.Fatal(err)
	}
	if int64(buf.Len()) != img.Size() {
		t.Fatalf("image wrote %d bytes, Size says %d", buf.Len(), img.Size())
	}
	return buf.Bytes()
}

func installImage(t *testing.T, dst *Store, data []byte) error {
	t.Helper()
	img, err := dst.ReadImage(context.Background(), bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return err
	}
	return dst.RestoreImage(img)
}

// checkArena verifies the reference accounting: every live ref is inside its
// segment, per-segment live bytes equal the refs, the registry holds exactly
// the sealed segments with live bytes, and nothing mostly dead is left behind.
func checkArena(t *testing.T, s *Store) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	a := &s.arena
	live := map[*segment]int{}
	for _, e := range s.entries {
		for _, v := range e.versions {
			r := v.ref
			if int(r.off)+int(r.n) > r.seg.used || binary.LittleEndian.Uint64(r.record()) != v.Rev || string(r.key()) != e.key {
				t.Fatalf("key %q rev %d has a corrupt ref", e.key, v.Rev)
			}
			live[r.seg] += int(r.n)
		}
	}
	var resident int64
	if a.active != nil {
		resident += int64(len(a.active.buf))
	}
	for seg := range a.sealed {
		resident += int64(len(seg.buf))
		if seg == a.active || seg.live == 0 || seg.live != live[seg] {
			t.Fatalf("sealed segment %d: live %d, refs %d", seg.id, seg.live, live[seg])
		}
		if seg.live*2 <= len(seg.buf) {
			t.Fatalf("sealed segment %d is mostly dead: %d of %d", seg.id, seg.live, len(seg.buf))
		}
	}
	for seg, n := range live {
		if _, ok := a.sealed[seg]; !ok && seg != a.active {
			t.Fatalf("live segment %d (%d bytes) is not registered", seg.id, n)
		}
	}
	if a.active != nil && a.active.live != live[a.active] {
		t.Fatalf("active live %d, refs %d", a.active.live, live[a.active])
	}
	if resident != a.resident {
		t.Fatalf("resident %d, want %d", a.resident, resident)
	}
	// The location tree is exactly the set of live refs, in physical order.
	var records, recordBytes int64
	var prev loc
	a.locs.Ascend(func(l loc) bool {
		if prev.seg != nil && !lessLoc(prev, l) {
			t.Fatalf("location tree out of order at segment %d offset %d", l.seg.id, l.off)
		}
		prev = l
		records++
		recordBytes += int64(l.n)
		return true
	})
	var wantRecords, wantBytes int64
	for _, e := range s.entries {
		for _, v := range e.versions {
			wantRecords++
			wantBytes += int64(v.ref.n)
			if _, ok := a.locs.Get(loc{v.ref.seg, v.ref.off, v.ref.n}); !ok {
				t.Fatalf("key %q rev %d is missing from the location tree", e.key, v.Rev)
			}
		}
	}
	if records != wantRecords || recordBytes != wantBytes || int64(a.locs.Len()) != wantRecords || a.liveBytes != wantBytes {
		t.Fatalf("location tree has %d records, %d bytes (liveBytes %d); refs have %d, %d", records, recordBytes, a.liveBytes, wantRecords, wantBytes)
	}
}

func TestImageOldViewSurvivesWritesDeleteAndEviction(t *testing.T) {
	cfg := Config{MaxVersions: 3, MaxBytes: 6000, MaxValueBytes: 200}
	s := smallStore(t, cfg)
	for i := 0; i < 60; i++ {
		put(t, s, fmt.Sprintf("k%d", i%25), strings.Repeat(string(rune('a'+i%26)), 40+i), nil)
	}
	checkArena(t, s)
	want := dumpOf(s)
	wantJSON, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	img := s.CaptureImage()
	before := imageBytes(t, img)

	// New versions, replacement of history, delete of the last and a middle
	// version, deletion of a key, heavy eviction and reclamation after the capture.
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 400; i++ {
		key := fmt.Sprintf("k%d", rng.Intn(40))
		switch rng.Intn(5) {
		case 0:
			s.Delete(key, 0)
		case 1:
			if vs := s.Versions(key); len(vs) > 1 {
				s.Delete(key, vs[len(vs)/2].Rev)
			}
		case 2:
			if vs := s.Versions(key); len(vs) > 0 {
				s.Delete(key, vs[len(vs)-1].Rev)
			}
		default:
			put(t, s, key, strings.Repeat("z", 20+rng.Intn(180)), nil)
		}
		checkArena(t, s)
	}
	if err := s.ReplaceVersions("k1", []Version{{Rev: 1 << 40, Data: []byte("replaced")}}); err != nil {
		t.Fatal(err)
	}
	checkArena(t, s)
	if reflect.DeepEqual(dumpOf(s), want) {
		t.Fatal("test did not change the store")
	}

	if after := imageBytes(t, img); !bytes.Equal(before, after) {
		t.Fatal("captured image changed after later writes")
	}
	dst := smallStore(t, cfg)
	if err := installImage(t, dst, before); err != nil {
		t.Fatal(err)
	}
	if got := dumpOf(dst); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored image differs\n got %+v\nwant %+v", got, want)
	}
	checkInvariants(t, dst)
	checkArena(t, dst)
	if got, _ := dst.Checkpoint(); !bytes.Equal(got, wantJSON) {
		t.Fatal("restored store does not produce the original JSON checkpoint")
	}
	// The restored store keeps working: revisions continue after the global seq.
	if r := put(t, dst, "next", "v", nil); r.Rev != want.Seq+1 {
		t.Fatalf("next revision %d, want %d", r.Rev, want.Seq+1)
	}
	checkArena(t, dst)
}

func TestImageDeadlineLayout(t *testing.T) {
	s := newStore(t, Config{})
	if _, err := s.PutWithExpiration("k", nil, nil, 123); err != nil {
		t.Fatal(err)
	}
	data := imageBytes(t, s.CaptureImage())
	row := data[imageHeader : imageHeader+21]
	if string(data[:8]) != "ORACARN3" || binary.LittleEndian.Uint32(row) != 1 || binary.LittleEndian.Uint64(row[4:]) != 123 || binary.LittleEndian.Uint64(row[12:]) != 1 || row[20] != 'k' {
		t.Fatalf("unexpected deadline row: %x", row)
	}
}

func TestImageWritesOnlyLiveRanges(t *testing.T) {
	s := smallStore(t, Config{MaxVersions: 1, MaxBytes: 1 << 20, MaxValueBytes: 100})
	for i := 0; i < 200; i++ { // 199 of 200 records per key are dead
		put(t, s, "k", strings.Repeat("x", 90), nil)
	}
	img := s.CaptureImage()
	rec := int64(recordHeader + 1 + 90)
	if want := int64(imageHeader) + 21 + rec; img.Size() != want {
		t.Fatalf("image size %d, want %d (header, one key, one live record)", img.Size(), want)
	}
	checkArena(t, s)
}

func TestImageRejectsBrokenInputWithoutMutation(t *testing.T) {
	cfg := Config{MaxVersions: 3, MaxBytes: 1 << 20, MaxValueBytes: 100}
	src := smallStore(t, cfg)
	for i := 0; i < 6; i++ {
		put(t, src, fmt.Sprintf("k%d", i%3), fmt.Sprintf("value-%d", i), nil)
	}
	good := imageBytes(t, src.CaptureImage())
	other := newStore(t, Config{MaxVersions: 2, MaxBytes: 1 << 20, MaxValueBytes: 100})

	// Offsets: header 0..64, order table (3 keys of "[len][deadline][latest]kN" = 22 bytes), records.
	order := imageHeader
	records := order + 66
	patch := func(f func(b []byte)) func([]byte) []byte {
		return func(b []byte) []byte { b = bytes.Clone(b); f(b); return b }
	}
	cases := map[string]func([]byte) []byte{
		"truncated":       func(b []byte) []byte { return b[:len(b)-1] },
		"extra bytes":     func(b []byte) []byte { return append(bytes.Clone(b), 0) },
		"short header":    func(b []byte) []byte { return b[:20] },
		"bad magic":       patch(func(b []byte) { b[0] = 'X' }),
		"config mismatch": patch(func(b []byte) { b[8]++ }),
		"zero records":    patch(func(b []byte) { binary.LittleEndian.PutUint64(b[40:], 0) }),
		"more keys":       patch(func(b []byte) { binary.LittleEndian.PutUint64(b[32:], 4) }),
		"record bytes":    patch(func(b []byte) { binary.LittleEndian.PutUint64(b[48:], 1<<60) }),
		"zero key length": patch(func(b []byte) { binary.LittleEndian.PutUint32(b[order:], 0) }),
		"huge key length": patch(func(b []byte) { binary.LittleEndian.PutUint32(b[order:], 1<<31) }),
		"duplicate key":   patch(func(b []byte) { copy(b[order+22:], b[order:order+22]) }),
		"latest zero":     patch(func(b []byte) { binary.LittleEndian.PutUint64(b[order+12:], 0) }),
		"rev zero":        patch(func(b []byte) { binary.LittleEndian.PutUint64(b[records:], 0) }),
		"rev above seq":   patch(func(b []byte) { binary.LittleEndian.PutUint64(b[records:], 1<<50) }),
		"data too long":   patch(func(b []byte) { binary.LittleEndian.PutUint32(b[records+12:], 101) }),
		"unknown key":     patch(func(b []byte) { b[records+recordHeader] = 'Z' }),
		"repeated rev": patch(func(b []byte) {
			// Physical order is k0 k1 k2 k0 ...: make the 4th record (k0) repeat
			// the revision of the 1st.
			first := binary.LittleEndian.Uint64(b[records:])
			binary.LittleEndian.PutUint64(b[records+3*(recordHeader+2+len("value-0")):], first)
		}),
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			dst := smallStore(t, cfg)
			put(t, dst, "keep", "me", nil)
			wantDump := dumpOf(dst)
			wantJSON, _ := dst.Checkpoint()
			data := mutate(good)
			if err := installImage(t, dst, data); err == nil {
				t.Fatal("broken image was accepted")
			}
			if !reflect.DeepEqual(dumpOf(dst), wantDump) {
				t.Fatal("rejected image changed the store")
			}
			if got, _ := dst.Checkpoint(); !bytes.Equal(got, wantJSON) {
				t.Fatal("rejected image changed the checkpoint")
			}
			checkArena(t, dst)
		})
	}
	t.Run("other config", func(t *testing.T) {
		if err := installImage(t, other, good); err == nil {
			t.Fatal("image from a different Config was accepted")
		}
	})
	t.Run("not installable twice", func(t *testing.T) {
		dst := smallStore(t, cfg)
		img, err := dst.ReadImage(context.Background(), bytes.NewReader(good), int64(len(good)))
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.RestoreImage(img); err != nil {
			t.Fatal(err)
		}
		if err := dst.RestoreImage(img); err == nil {
			t.Fatal("image installed twice")
		}
		if err := dst.RestoreImage(src.CaptureImage()); err == nil {
			t.Fatal("captured image is installable")
		}
	})
	t.Run("cancelled read", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := smallStore(t, cfg).ReadImage(ctx, bytes.NewReader(good), int64(len(good))); err == nil {
			t.Fatal("cancelled read succeeded")
		}
	})
	t.Run("good", func(t *testing.T) {
		dst := smallStore(t, cfg)
		if err := installImage(t, dst, good); err != nil || !reflect.DeepEqual(dumpOf(dst), dumpOf(src)) {
			t.Fatalf("good image: %v", err)
		}
	})
}

// A header that claims far more than the stream delivers must not allocate it.
func TestImageReadAllocatesWhatArrives(t *testing.T) {
	cfg := Config{MaxVersions: 3, MaxBytes: 1 << 30, MaxValueBytes: 1 << 20}
	s := newStore(t, cfg)
	put(t, s, "k", "v", nil)
	data := imageBytes(t, s.CaptureImage())
	binary.LittleEndian.PutUint64(data[48:], uint64(len(data))+1<<30) // recordBytes claim
	var m1, m2 runtime.MemStats
	runtime.ReadMemStats(&m1)
	_, err := s.ReadImage(context.Background(), bytes.NewReader(data), int64(len(data)))
	runtime.ReadMemStats(&m2)
	if err == nil || m2.TotalAlloc-m1.TotalAlloc > 8<<20 {
		t.Fatalf("lying header: err %v, allocated %d", err, m2.TotalAlloc-m1.TotalAlloc)
	}
}

func TestArenaReclaimsFragmentationAndFreesDeadSegments(t *testing.T) {
	cfg := Config{MaxVersions: 1, MaxBytes: 1 << 30, MaxValueBytes: 100}
	s := smallStore(t, cfg)
	rng := rand.New(rand.NewSource(7))
	// Churn with a stable live set: dead records must not accumulate.
	for i := 0; i < 20000; i++ {
		put(t, s, fmt.Sprintf("k%d", rng.Intn(300)), strings.Repeat("v", 10+rng.Intn(90)), nil)
		if i%7 == 0 {
			s.Delete(fmt.Sprintf("k%d", rng.Intn(300)), 0)
		}
		if i%97 == 0 {
			checkArena(t, s)
		}
	}
	checkArena(t, s)
	s.mu.Lock()
	var live int64
	for _, e := range s.entries {
		for _, v := range e.versions {
			live += int64(v.ref.n)
		}
	}
	resident := s.arena.resident
	s.mu.Unlock()
	// Documented bound: sealed segments hold under 2x live, plus the active segment.
	if limit := 2*live + int64(s.arena.segSize); resident > limit {
		t.Fatalf("resident %d exceeds the bound %d for %d live bytes", resident, limit, live)
	}

	// A sealed segment with no live bytes is not kept by the Store; an image keeps
	// it for exactly as long as the image exists.
	s2 := smallStore(t, cfg)
	for i := 0; i < 40; i++ {
		put(t, s2, fmt.Sprintf("a%d", i), strings.Repeat("x", 90), nil)
	}
	s2.mu.Lock()
	var first *segment
	for seg := range s2.arena.sealed {
		if first == nil || seg.id < first.id {
			first = seg
		}
	}
	s2.mu.Unlock()
	if first == nil {
		t.Fatal("no sealed segment")
	}
	w := weak.Make(first)
	img := s2.CaptureImage()
	first = nil
	for i := 0; i < 40; i++ {
		s2.Delete(fmt.Sprintf("a%d", i), 0)
	}
	checkArena(t, s2)
	runtime.GC()
	if w.Value() == nil {
		t.Fatal("segment referenced by an image was freed")
	}
	runtime.KeepAlive(img)
	img = nil
	runtime.GC()
	runtime.GC()
	if w.Value() != nil {
		t.Fatal("dead sealed segment is still reachable from the Store")
	}
}

func TestPagesShareSealedRecordsAcrossActivation(t *testing.T) {
	src := newStore(t, Config{})
	keep := func(k string) bool { return k != "foreign" }
	for i, k := range []string{"a", "b", "foreign", "c", "a", "d"} {
		if _, err := src.PutWithExpiration(k, bytes.Repeat([]byte{byte(i)}, 2000), nil, int64(100+i)); err != nil {
			t.Fatal(err)
		}
	}
	pages, err := src.CapturePages(keep, 4500, 10000)
	if err != nil || len(pages) < 3 {
		t.Fatal(len(pages), err)
	}
	if _, err := src.CapturePages(keep, 1000, 1000); err != ErrNoSpace {
		t.Fatal("indivisible key accepted", err)
	}
	src.RemoveSubset(keep)
	stage, live := newStore(t, Config{}), newStore(t, Config{})
	var first []byte
	for i, p := range pages {
		raw := imageBytes(t, p)
		if i == 0 {
			first = raw
			if stage.AppendPage(raw, func(string) bool { return false }) == nil || stage.Stats().Keys != 0 {
				t.Fatal("accepted foreign key")
			}
		}
		if err := stage.AppendPage(raw, keep); err != nil {
			t.Fatal(err)
		}
		if stage.AppendPage(raw, keep) == nil {
			t.Fatal("accepted overlapping page")
		}
	}
	checkArena(t, stage)
	live.ActivateImport(stage)
	checkArena(t, live)
	stage.RemoveSubset(keep)
	got := dumpOf(live)
	if got.Seq != 6 || !reflect.DeepEqual(got.Keys, []string{"d", "a", "c", "b"}) || len(got.Vers["a"]) != 2 || got.Vers["a"][0].Rev != 1 || got.Vers["a"][1].Rev != 5 {
		t.Fatal("bad order, revisions or sequence")
	}
	v := live.PeekBorrowed("b", 0).Version.Data
	if i := bytes.Index(first, v); i < 0 || len(v) != 2000 || &v[0] != &first[i] {
		t.Fatal("activation copied immutable records")
	}
	if expired, err := live.Expire(103, 1); err != nil || len(expired) != 1 || expired[0] != "b" {
		t.Fatal(expired, err)
	}
	checkArena(t, live)
}

func TestDeletedLatestSurvivesReplicaBatchAndPage(t *testing.T) {
	s := newStore(t, Config{})
	for _, key := range []string{"empty", "history"} {
		changes := []ReplicaChange{{Key: key, Version: Version{Rev: 1}, Retained: 1}, {Key: key, Version: Version{Rev: 2}, Retained: 2}, {Key: key, Version: Version{Rev: 2}, Delete: true}}
		if key == "empty" {
			changes = append(changes, ReplicaChange{Key: key, Version: Version{Rev: 1}, Delete: true})
		}
		if err := s.ApplyReplicaBatch(changes); err != nil {
			t.Fatal(err)
		}
	}
	keep := func(string) bool { return true }
	pages, err := s.CapturePages(keep, 1, 1<<20)
	if err != nil || len(pages) != 2 {
		t.Fatal(len(pages), err)
	}
	dst := newStore(t, s.Config())
	for _, page := range pages {
		if err := dst.AppendPage(imageBytes(t, page), keep); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"empty", "history"} {
		if got := dst.Peek(key, 0); got.Status != GetMiss || got.LatestRev != 2 {
			t.Fatal(key, got)
		}
		stale := uint64(1)
		if got, err := dst.Put(key, nil, &stale); err != nil || got.Status != PutConflict || got.Rev != 2 {
			t.Fatal(key, got, err)
		}
	}
	if dst.Peek("history", 1).Status != GetHit {
		t.Fatal("lost retained version")
	}
}
