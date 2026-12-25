package store

import (
	"encoding/binary"
	"math"

	"github.com/google/btree"
)

// Immutable version records live in Go []byte segments:
//
//	[rev u64 LE][keylen u32 LE][datalen u32 LE][key][data]
//
// A record never changes after it is appended. Segments are kept alive by Go
// references only: version refs, frozen views and in-flight snapshot images.
// There are no per-record reference counts. The arena registers a sealed
// segment only while it still has live bytes, so a fully dead segment is
// collectable as soon as the last view of it is gone.
// A zero revision (never assigned) marks an extended record. Its trailer
// holds the real revision and the source version, both little-endian.
const (
	versionTrailer = 16
	recordHeader   = 16
	segmentBytes   = 256 << 10
	maxRecord      = math.MaxUint32
)

// segment buf is allocated once at full length and never reassigned, so a
// frozen view can read it without the Store mutex. used, live and queued belong
// to the owning arena and are guarded by Store.mu.
type segment struct {
	id     uint64
	buf    []byte
	used   int
	live   int
	queued bool
}

// ref is a relocatable reference to one record: bytes [off, off+n) of seg.
type ref struct {
	seg    *segment
	off, n uint32
}

func (r ref) record() []byte { return r.seg.buf[r.off : r.off+r.n] }

func (r ref) key() []byte {
	b := r.record()
	return b[recordHeader : recordHeader+binary.LittleEndian.Uint32(b[8:])]
}

func trailerSize(header []byte) int {
	if binary.LittleEndian.Uint64(header) == 0 {
		return versionTrailer
	}
	return 0
}

func recordRevision(b []byte) uint64 {
	if trailerSize(b) != 0 {
		return binary.LittleEndian.Uint64(b[len(b)-versionTrailer:])
	}
	return binary.LittleEndian.Uint64(b)
}

func (r ref) sourceVersion() *int64 {
	b := r.record()
	if trailerSize(b) == 0 {
		return nil
	}
	return new(int64(binary.LittleEndian.Uint64(b[len(b)-8:])))
}

func (r ref) data() []byte {
	b := r.record()
	end := len(b) - trailerSize(b)
	data := b[recordHeader+binary.LittleEndian.Uint32(b[8:]) : end : end]
	if len(data) == 0 {
		return nil
	} // Keep empty payloads encoded as null in JSON checkpoints.
	return data
}

// stored is a retained version in an entry. Rev stays exported-style for the
// invariant checks that already read it.
type stored struct {
	Rev uint64
	ref ref
}

func (v stored) size() int64 {
	return int64(versionOverhead + int(v.ref.n) - recordHeader - len(v.ref.key()))
}

func recordSize(key string, data []byte, version *int64) int64 {
	return recordHeader + int64(len(key)) + payloadSize(data, version)
}

func payloadSize(data []byte, version *int64) int64 {
	n := int64(len(data))
	if version != nil {
		n += versionTrailer
	}
	return n
}

// loc is an immutable item of the location tree: one live record, ordered by
// the physical position (segment id, offset). The tree is the arena's index of
// live records. A checkpoint image clones it in O(1) and streams the live
// ranges from the clone, so neither capture nor write scans keys, collects the
// records or sorts them.
type loc struct {
	seg    *segment
	off, n uint32
}

func lessLoc(a, b loc) bool {
	if a.seg.id != b.seg.id {
		return a.seg.id < b.seg.id
	}
	return a.off < b.off
}

type arena struct {
	segSize  int
	nextID   uint64
	active   *segment
	sealed   map[*segment]struct{} // sealed segments with live > 0
	sparse   []*segment            // sealed segments at most half live
	resident int64                 // bytes of the active and registered segments

	locs      *btree.BTreeG[loc] // every live record; Len is the record count
	liveBytes int64              // sum of n over locs
	versioned int                // live records with a source version; snapshot capture stays O(1)
}

func newArena(segSize int) arena {
	return arena{segSize: segSize, sealed: make(map[*segment]struct{}), locs: btree.NewG(treeDegree, lessLoc)}
}

// track registers a record that reserve has just handed out as live.
func (a *arena) track(r ref) {
	a.locs.ReplaceOrInsert(loc{r.seg, r.off, r.n})
	a.liveBytes += int64(r.n)
	if trailerSize(r.record()) != 0 {
		a.versioned++
	}
}

// segmentSizeFor leaves tail waste below 1/8 of a segment for ordinary records.
func segmentSizeFor(cfg Config) int {
	return int(max(int64(segmentBytes), min(8*(int64(cfg.MaxValueBytes)+recordHeader+64), 1<<30)))
}

// reserve returns n writable bytes at the end of the active segment, sealing it
// and starting a new one when the record does not fit.
func (a *arena) reserve(n int) (*segment, int) {
	if a.active == nil || len(a.active.buf)-a.active.used < n {
		a.seal()
		a.nextID++
		a.active = &segment{id: a.nextID, buf: make([]byte, max(a.segSize, n))}
		a.resident += int64(len(a.active.buf))
	}
	seg := a.active
	off := seg.used
	seg.used += n
	seg.live += n
	return seg, off
}

func (a *arena) seal() {
	seg := a.active
	a.active = nil
	if seg == nil {
		return
	}
	if seg.live == 0 {
		a.resident -= int64(len(seg.buf))
		return
	}
	a.sealed[seg] = struct{}{}
	a.markSparse(seg)
}

func (a *arena) markSparse(seg *segment) {
	if !seg.queued && seg.live*2 <= len(seg.buf) {
		seg.queued = true
		a.sparse = append(a.sparse, seg)
	}
}

// add appends a record for (key, rev, data).
func (a *arena) add(key string, rev uint64, data []byte, version *int64) ref {
	n := int(recordSize(key, data, version))
	seg, off := a.reserve(n)
	b := seg.buf[off : off+n]
	if version != nil {
		binary.LittleEndian.PutUint64(b[n-versionTrailer:], rev)
		binary.LittleEndian.PutUint64(b[n-8:], uint64(*version))
		rev = 0
	}
	binary.LittleEndian.PutUint64(b, rev)
	binary.LittleEndian.PutUint32(b[8:], uint32(len(key)))
	binary.LittleEndian.PutUint32(b[12:], uint32(len(data)))
	copy(b[recordHeader:], key)
	copy(b[recordHeader+len(key):], data)
	r := ref{seg, uint32(off), uint32(n)}
	a.track(r)
	return r
}

// addRaw copies an existing record, for relocation.
func (a *arena) addRaw(rec []byte) ref {
	seg, off := a.reserve(len(rec))
	copy(seg.buf[off:], rec)
	r := ref{seg, uint32(off), uint32(len(rec))}
	a.track(r)
	return r
}

// drop marks r dead. The bytes stay readable for frozen views.
func (a *arena) drop(r ref) {
	a.locs.Delete(loc{r.seg, r.off, r.n})
	a.liveBytes -= int64(r.n)
	if trailerSize(r.record()) != 0 {
		a.versioned--
	}
	seg := r.seg
	seg.live -= int(r.n)
	if seg == a.active {
		return
	}
	if seg.live == 0 {
		if _, ok := a.sealed[seg]; ok {
			delete(a.sealed, seg)
			a.resident -= int64(len(seg.buf))
		}
		return
	}
	a.markSparse(seg)
}

// reclaim packs the live records of mostly dead sealed segments into the active
// segment. Each pass copies at most half of the capacity it frees. Lists of
// versions are replaced rather than edited because frozen views may share them.
func (s *Store) reclaim() {
	a := &s.arena
	for len(a.sparse) > 0 {
		seg := a.sparse[len(a.sparse)-1]
		a.sparse[len(a.sparse)-1] = nil
		a.sparse = a.sparse[:len(a.sparse)-1]
		seg.queued = false
		if _, ok := a.sealed[seg]; !ok || seg.live*2 > len(seg.buf) {
			continue
		}
		for off := 0; off < seg.used; {
			rec := seg.buf[off:]
			klen := int(binary.LittleEndian.Uint32(rec[8:]))
			dlen := int(binary.LittleEndian.Uint32(rec[12:]))
			n := recordHeader + klen + dlen + trailerSize(rec)
			rev := recordRevision(rec[:n])
			if e := s.entries[string(rec[recordHeader:recordHeader+klen])]; e != nil {
				for i, v := range e.versions {
					if v.Rev == rev && v.ref.seg == seg && int(v.ref.off) == off {
						next := append([]stored(nil), e.versions...)
						next[i].ref = a.addRaw(rec[:n])
						e.versions = next
						a.drop(v.ref)
						break
					}
				}
			}
			off += n
		}
	}
}
