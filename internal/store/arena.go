package store

import (
	"encoding/binary"
	"math"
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
const (
	recordHeader = 16
	segmentBytes = 256 << 10
	maxRecord    = math.MaxUint32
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

func (r ref) data() []byte {
	b := r.record()
	return b[recordHeader+binary.LittleEndian.Uint32(b[8:]):]
}

// stored is a retained version in an entry. Rev stays exported-style for the
// invariant checks that already read it.
type stored struct {
	Rev uint64
	ref ref
}

func (v stored) dataLen() int { return int(v.ref.n) - recordHeader - len(v.ref.key()) }

type arena struct {
	segSize  int
	nextID   uint64
	active   *segment
	sealed   map[*segment]struct{} // sealed segments with live > 0
	sparse   []*segment            // sealed segments at most half live
	resident int64                 // bytes of the active and registered segments
}

func newArena(segSize int) arena {
	return arena{segSize: segSize, sealed: make(map[*segment]struct{})}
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
func (a *arena) add(key string, rev uint64, data []byte) ref {
	n := recordHeader + len(key) + len(data)
	seg, off := a.reserve(n)
	b := seg.buf[off : off+n]
	binary.LittleEndian.PutUint64(b, rev)
	binary.LittleEndian.PutUint32(b[8:], uint32(len(key)))
	binary.LittleEndian.PutUint32(b[12:], uint32(len(data)))
	copy(b[recordHeader:], key)
	copy(b[recordHeader+len(key):], data)
	return ref{seg, uint32(off), uint32(n)}
}

// addRaw copies an existing record, for relocation.
func (a *arena) addRaw(rec []byte) ref {
	seg, off := a.reserve(len(rec))
	copy(seg.buf[off:], rec)
	return ref{seg, uint32(off), uint32(len(rec))}
}

// drop marks r dead. The bytes stay readable for frozen views.
func (a *arena) drop(r ref) {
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
		a.sparse = a.sparse[:len(a.sparse)-1]
		seg.queued = false
		if _, ok := a.sealed[seg]; !ok || seg.live*2 > len(seg.buf) {
			continue
		}
		for off := 0; off < seg.used; {
			rec := seg.buf[off:]
			klen := int(binary.LittleEndian.Uint32(rec[8:]))
			dlen := int(binary.LittleEndian.Uint32(rec[12:]))
			n := recordHeader + klen + dlen
			rev := binary.LittleEndian.Uint64(rec)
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
