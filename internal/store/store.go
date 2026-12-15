package store

import (
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/google/btree"
)

const (
	DefaultMaxVersions   = 3
	DefaultMaxBytes      = 1280 << 20
	DefaultMaxValueBytes = 10 << 10
)

const (
	keyOverhead     = 64
	versionOverhead = 32
)

var ErrRevisionsExhausted = errors.New("store: revision sequence exhausted")

type Config struct {
	MaxVersions   int
	MaxBytes      int64
	MaxValueBytes int
}

func (c Config) withDefaults() Config {
	if c.MaxVersions == 0 {
		c.MaxVersions = DefaultMaxVersions
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = DefaultMaxBytes
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = DefaultMaxValueBytes
	}
	return c
}

type Version struct {
	Rev  uint64
	Data []byte
}

type GetStatus int

const (
	GetMiss GetStatus = iota
	GetHit
	GetVersionNotFound
)

type GetResult struct {
	Status    GetStatus
	Version   Version
	LatestRev uint64
}

type PutStatus int

const (
	PutOK PutStatus = iota
	PutConflict
	PutTooLarge
)

type PutResult struct {
	Status PutStatus
	Rev    uint64
}

type Stats struct {
	Keys  int
	Bytes int64
}

// entry is the mutable per-key record behind the map. versions is never edited
// in place: every change installs a new slice, so a slice that was once shared
// with a frozen view stays valid.
type entry struct {
	key      string
	versions []stored
	size     int64
	rec      uint64 // recency, the entry's position in state.order
}

// recency is an immutable item of the recency tree. Its position is the
// explicit counter assigned when the key was last written or read with
// promotion, not the revision of its latest surviving version: deleting a
// version leaves the position alone.
type recency struct {
	rec uint64
	key string
}

func lessRecency(a, b recency) bool { return a.rec < b.rec }

const treeDegree = 32

func (e *entry) latest() uint64 { return e.versions[len(e.versions)-1].Rev }

func (e *entry) computeSize() int64 {
	size := int64(keyOverhead + len(e.key))
	for _, v := range e.versions {
		size += int64(versionOverhead + v.dataLen())
	}
	return size
}

// state is everything a restore replaces. It can be built detached from a Store.
//
// order is a copy-on-write tree: the most recently used key has the largest
// recency and the eviction victim the smallest. clock is the last recency
// assigned. orderBytes is the sum of 4+len(key) over the keys, kept
// incrementally for the image header.
type state struct {
	entries    map[string]*entry
	order      *btree.BTreeG[recency]
	clock      uint64
	used       int64
	orderBytes int64
	arena      arena
}

func newState(cfg Config) state {
	return state{
		entries: make(map[string]*entry),
		order:   btree.NewG(treeDegree, lessRecency),
		arena:   newArena(segmentSizeFor(cfg)),
	}
}

// insert links a new key at the front.
func (st *state) insert(e *entry) {
	st.clock++
	e.rec = st.clock
	st.order.ReplaceOrInsert(recency{e.rec, e.key})
	st.entries[e.key] = e
	st.orderBytes += 4 + int64(len(e.key))
}

// touch moves a linked key to the front.
func (st *state) touch(e *entry) {
	if e.rec == st.clock {
		return
	}
	st.order.Delete(recency{e.rec, e.key})
	st.clock++
	e.rec = st.clock
	st.order.ReplaceOrInsert(recency{e.rec, e.key})
}

func (st *state) unlink(e *entry) {
	st.order.Delete(recency{e.rec, e.key})
	delete(st.entries, e.key)
	st.orderBytes -= 4 + int64(len(e.key))
}

// setOrder links entries given from the front to the back, for a restore. The
// entries must already be in st.entries.
func (st *state) setOrder(front []*entry) {
	n := uint64(len(front))
	for i, e := range front {
		e.rec = n - uint64(i)
		st.order.ReplaceOrInsert(recency{e.rec, e.key})
		st.orderBytes += 4 + int64(len(e.key))
	}
	st.clock = n
}

type Store struct {
	mu  sync.Mutex
	cfg Config
	seq uint64
	state
}

func New(cfg Config) (*Store, error) {
	cfg = cfg.withDefaults()
	switch {
	case cfg.MaxVersions < 1:
		return nil, fmt.Errorf("store: MaxVersions must be >= 1, got %d", cfg.MaxVersions)
	case cfg.MaxValueBytes < 1:
		return nil, fmt.Errorf("store: MaxValueBytes must be >= 1, got %d", cfg.MaxValueBytes)
	case cfg.MaxBytes < int64(keyOverhead+versionOverhead+cfg.MaxValueBytes):

		return nil, fmt.Errorf("store: MaxBytes %d is too small for a %d-byte value", cfg.MaxBytes, cfg.MaxValueBytes)
	}
	return &Store{cfg: cfg, state: newState(cfg)}, nil
}

func (s *Store) Config() Config { return s.cfg }

// Get returns a version and promotes the key in the LRU order.
func (s *Store) Get(key string, rev uint64) GetResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(key, rev, true, false)
}

// Peek is Get without the LRU promotion. Replicated state machines use it so
// that reads, which are served by one replica only, never change eviction order.
func (s *Store) Peek(key string, rev uint64) GetResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(key, rev, false, false)
}

func (s *Store) lookup(key string, rev uint64, touch, borrow bool) GetResult {
	e := s.entries[key]
	if e == nil {
		return GetResult{Status: GetMiss}
	}
	if touch {
		s.touch(e)
	}
	latest := e.latest()
	if rev == 0 {
		rev = latest
	}
	for _, v := range e.versions {
		if v.Rev == rev {
			data := v.ref.data()
			if borrow {
				data = data[:len(data):len(data)]
			} else {
				data = clone(data)
			}
			return GetResult{Status: GetHit, Version: Version{Rev: v.Rev, Data: data}, LatestRev: latest}
		}
	}
	return GetResult{Status: GetVersionNotFound, LatestRev: latest}
}

func (s *Store) Put(key string, data []byte, expectedRev *uint64) (PutResult, error) {
	if len(data) > s.cfg.MaxValueBytes || int64(len(key))+int64(len(data))+recordHeader > maxRecord {
		return PutResult{Status: PutTooLarge}, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.entries[key]
	var latest uint64
	if e != nil {
		latest = e.latest()
	}
	if expectedRev != nil && *expectedRev != latest {
		return PutResult{Status: PutConflict, Rev: latest}, nil
	}
	if s.seq == math.MaxUint64 {
		return PutResult{}, ErrRevisionsExhausted
	}
	s.seq++
	rev := s.seq

	if e == nil {
		e = &entry{key: key}
		s.insert(e)
	} else {
		s.touch(e)
	}
	old := e.versions
	skip := max(0, len(old)+1-s.cfg.MaxVersions)
	next := make([]stored, 0, len(old)+1-skip)
	next = append(next, old[skip:]...)
	next = append(next, stored{Rev: rev, ref: s.arena.add(key, rev, data)})
	s.dropVersions(old[:skip])
	e.versions = next
	s.resize(e)
	s.evict(e)
	s.reclaim()
	return PutResult{Status: PutOK, Rev: rev}, nil
}

func (s *Store) dropVersions(vs []stored) {
	for _, v := range vs {
		s.arena.drop(v.ref)
	}
}

func (s *Store) Delete(key string, rev uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.entries[key]
	if e == nil {
		return false
	}
	if rev == 0 {
		s.remove(e)
		s.reclaim()
		return true
	}
	for i, v := range e.versions {
		if v.Rev == rev {
			s.arena.drop(v.ref)
			e.versions = append(e.versions[:i:i], e.versions[i+1:]...)
			if len(e.versions) == 0 {
				s.remove(e)
			} else {
				s.resize(e)
			}
			s.reclaim()
			return true
		}
	}
	return false
}

func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{Keys: len(s.entries), Bytes: s.used}
}

func (s *Store) resize(e *entry) {
	size := e.computeSize()
	s.used += size - e.size
	e.size = size
}

func (s *Store) remove(e *entry) {
	s.dropVersions(e.versions)
	s.used -= e.size
	s.unlink(e)
}

func (s *Store) evict(keep *entry) {
	for s.used > s.cfg.MaxBytes {
		victim, _ := s.order.Min()
		oldest := s.entries[victim.key]
		if oldest != keep {
			s.remove(oldest)
			continue
		}
		if len(keep.versions) == 1 {
			return
		}
		s.arena.drop(keep.versions[0].ref)
		keep.versions = append([]stored(nil), keep.versions[1:]...)
		s.resize(keep)
	}
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
