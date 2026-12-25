package store

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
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

func (c Config) validate() error {
	switch {
	case c.MaxVersions < 1:
		return fmt.Errorf("store: MaxVersions must be >= 1, got %d", c.MaxVersions)
	case c.MaxValueBytes < 1:
		return fmt.Errorf("store: MaxValueBytes must be >= 1, got %d", c.MaxValueBytes)
	case c.MaxBytes < keyOverhead+versionOverhead ||
		c.MaxBytes-(keyOverhead+versionOverhead) < int64(c.MaxValueBytes):
		return fmt.Errorf("store: MaxBytes %d is too small for a %d-byte value", c.MaxBytes, c.MaxValueBytes)
	}
	return nil
}

type Version struct {
	SourceVersion *int64
	Rev           uint64
	Data          []byte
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
	key                    string
	versions               []stored
	latestRev              uint64 // CAS revision survives a targeted delete, even with no history.
	size                   int64
	expiresAt, minDeadline int64
	older, newer           *entry
	priority               uint64
	rec                    uint64 // recency, the entry's position in state.order
}

// recency is an immutable item of the recency tree. Its position is the
// explicit counter assigned when the key was last written or read with
// promotion, not the revision of its latest surviving version: deleting a
// version leaves the position alone.
type recency struct {
	rec       uint64
	key       string
	expiresAt int64
	latestRev uint64
}

func lessRecency(a, b recency) bool { return a.rec < b.rec }

const treeDegree = 32

// SingleVersionBytes is the minimum memory budget needed to store a write.
func SingleVersionBytes(key string, data []byte, version *int64) int64 {
	return keyOverhead + int64(len(key)) + versionOverhead + payloadSize(data, version)
}

func (e *entry) computeSize() int64 {
	size := int64(keyOverhead + len(e.key))
	for _, v := range e.versions {
		size += v.size()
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
	reserved   int64
	deadlines  *entry
}

func newState(cfg Config) state {
	return state{
		entries: make(map[string]*entry),
		order:   btree.NewG(treeDegree, lessRecency),
		arena:   newArena(segmentSizeFor(cfg)),
	}
}

// Only appends to the newest end enter the deadline index, including on restore.
func (st *state) insert(e *entry) {
	st.entries[e.key] = e
	st.orderBytes += 4 + int64(len(e.key))
	st.linkNewest(e)
}

func (st *state) linkNewest(e *entry) {
	st.clock++
	e.rec = st.clock
	st.order.ReplaceOrInsert(recency{e.rec, e.key, e.expiresAt, e.latestRev})
	st.indexDeadline(e)
}

func (st *state) promote(e *entry, deadline int64) {
	if e.rec == st.clock && deadline <= e.expiresAt {
		return
	}
	st.unlink(e)
	e.expiresAt = max(e.expiresAt, deadline)
	st.linkNewest(e)
}

func (st *state) unlink(e *entry) {
	st.order.Delete(recency{rec: e.rec})
	if e.expiresAt > 0 {
		st.deadlines = st.deadlines.without(e)
	}
}

func (st *state) setOrder(front []*entry) {
	for _, e := range slices.Backward(front) {
		st.insert(e)
	}
}

type Store struct {
	mu  sync.Mutex
	cfg Config
	seq uint64
	state
}

func New(cfg Config) (*Store, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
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

// Deleting the latest revision leaves history and a CAS token, but no head.
func (e *entry) hasHead() bool {
	return e != nil && len(e.versions) != 0 && e.versions[len(e.versions)-1].Rev == e.latestRev
}

func (s *Store) lookup(key string, rev uint64, touch, borrow bool) GetResult {
	e := s.entries[key]
	if e == nil {
		return GetResult{Status: GetMiss}
	}
	latest := e.latestRev
	if rev == 0 {
		if !e.hasHead() {
			return GetResult{Status: GetMiss, LatestRev: latest}
		}
		rev = latest
	}
	for _, v := range e.versions {
		if v.Rev == rev {
			if touch {
				s.promote(e, 0)
			}
			data := v.ref.data()
			if borrow {
				data = data[:len(data):len(data)]
			} else {
				data = clone(data)
			}
			return GetResult{Status: GetHit, Version: Version{Rev: v.Rev, Data: data, SourceVersion: v.ref.sourceVersion()}, LatestRev: latest}
		}
	}
	return GetResult{Status: GetVersionNotFound, LatestRev: latest}
}

// CanAllocateRevisions checks whether the sequence can accommodate count
// writes. The Raft owner serializes the reservation and the writes it covers.
func (s *Store) CanAllocateRevisions(count int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(count) <= math.MaxUint64-s.seq
}

// Put stores data without expiration metadata.
func (s *Store) Put(key string, data []byte, expectedRev *uint64) (PutResult, error) {
	return s.PutPlanned(Write{Key: key, Data: data, ExpectedRev: expectedRev}, 0, nil)
}

// PutWithExpiration uses a replicated absolute deadline shared by all versions.
func (s *Store) PutWithExpiration(key string, data []byte, expectedRev *uint64, expiresAt int64) (PutResult, error) {
	if expiresAt <= 0 {
		return PutResult{}, fmt.Errorf("store: expiration deadline must be positive")
	}
	return s.PutPlanned(Write{Key: key, Data: data, ExpectedRev: expectedRev}, expiresAt, nil)
}

// PutPlan describes a write before it commits. Evicted keys are in LRU order.
// OnImport lists additional evictions if the staged bucket is activated later.
// PutBatchPlanned reports them once for the final LRU, separately from each plan.
type PutPlan struct {
	Rev       uint64
	ExpiresAt int64
	Trimmed   []uint64
	Retained  int
	Evicted   []string
	OnImport  []string
}

// PutPlanned calls admit under the store lock before changing values, revision
// or LRU. The callback must treat the plan as read-only and not reenter Store.
// A zero deadline requests no extension. The plan reports the effective deadline.
func (s *Store) PutPlanned(w Write, deadline int64, admit func(PutPlan) error) (PutResult, error) {
	if deadline < 0 {
		return PutResult{}, fmt.Errorf("store: invalid expiration deadline")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(w, deadline, admit, nil)
}

func (s *Store) putLocked(w Write, expiresAt int64, admit func(PutPlan) error, saveForBatch func(*entry)) (PutResult, error) {
	key, data, expectedRev := w.Key, w.Data, w.ExpectedRev
	// Even a single version must fit. A long key must not bypass MaxBytes.
	if len(data) > s.cfg.MaxValueBytes || recordSize(key, data, w.Version) > maxRecord || SingleVersionBytes(key, data, w.Version) > s.cfg.MaxBytes {
		return PutResult{Status: PutTooLarge}, nil
	}

	e := s.entries[key]
	var latest uint64
	if e != nil {
		latest = e.latestRev
	}
	if expectedRev != nil && *expectedRev != latest {
		return PutResult{Status: PutConflict, Rev: latest}, nil
	}
	if w.Version != nil && e.hasHead() {
		head := e.versions[len(e.versions)-1]
		if v := head.ref.sourceVersion(); v != nil && *w.Version <= *v {
			if *w.Version == *v && bytes.Equal(data, head.ref.data()) {
				return PutResult{Status: PutOK, Rev: latest}, nil
			}
			return PutResult{Status: PutConflict, Rev: latest}, nil
		}
	}
	if s.seq == math.MaxUint64 {
		return PutResult{}, ErrRevisionsExhausted
	}
	rev := s.seq + 1
	size := versionOverhead + payloadSize(data, w.Version)
	used := s.used
	var old []stored
	if e == nil {
		size += int64(keyOverhead + len(key))
	} else {
		expiresAt = max(expiresAt, e.expiresAt)
		old = e.versions
		size += e.size
		used -= e.size
	}
	first := 0
	dropOldest := func() {
		size -= old[first].size()
		first++
	}
	if len(old) == s.cfg.MaxVersions {
		dropOldest()
	}
	var victims []string
	var after recency
	if used+size > s.cfg.MaxBytes {
		s.order.Ascend(func(it recency) bool {
			victim := s.entries[it.key]
			if victim != e {
				victims = append(victims, it.key)
				used -= victim.size
			}
			after.rec = it.rec + 1
			return used+size > s.cfg.MaxBytes
		})
	}
	for used+size > s.cfg.MaxBytes && first < len(old) {
		dropOldest()
	}
	retained := len(old) - first + 1
	if admit != nil {
		plan := PutPlan{Rev: rev, ExpiresAt: expiresAt, Retained: retained, Evicted: victims}
		if saveForBatch == nil {
			plan.OnImport = s.importVictims(used+size, after, lruChange{old: e, newest: key})
		}
		for _, v := range old[:first] {
			plan.Trimmed = append(plan.Trimmed, v.Rev)
		}
		if err := admit(plan); err != nil {
			return PutResult{}, err
		}
	}
	for _, key := range victims {
		if saveForBatch != nil {
			saveForBatch(s.entries[key])
		}
		s.remove(s.entries[key])
	}
	if saveForBatch != nil && e != nil {
		saveForBatch(e)
	}
	if e == nil {
		e = &entry{key: key, expiresAt: expiresAt, latestRev: rev}
		s.insert(e)
	} else {
		s.unlink(e)
		e.latestRev = rev
		e.expiresAt = max(e.expiresAt, expiresAt)
		s.linkNewest(e)
	}
	s.dropVersions(old[:first])
	e.versions = make([]stored, retained)
	copy(e.versions, old[first:])
	e.versions[retained-1] = stored{Rev: rev, ref: s.arena.add(key, rev, data, w.Version)}
	s.used = used + size
	e.size = size
	s.seq = rev
	s.reclaim()
	return PutResult{Status: PutOK, Rev: rev}, nil
}

func (s *Store) dropVersions(vs []stored) {
	for _, v := range vs {
		s.arena.drop(v.ref)
	}
}

func (s *Store) Delete(key string, rev uint64) bool {
	deleted, _ := s.DeletePlanned(key, rev, nil)
	return deleted
}

// DeletePlanned checks the outbox against the LRU that would remain after
// this deletion. The callback runs under the lock before any mutation.
func (s *Store) DeletePlanned(key string, rev uint64, admit func(onImport []string) error) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.entries[key]
	if e == nil {
		return false, nil
	}
	var remaining int64
	var i int
	if rev != 0 {
		i = slices.IndexFunc(e.versions, func(v stored) bool { return v.Rev == rev })
		if i < 0 {
			return false, nil
		}
		remaining = e.size - e.versions[i].size()
	}
	if admit != nil {
		onImport := s.importVictims(s.used-e.size+remaining, recency{}, lruChange{old: e, remaining: remaining})
		if err := admit(onImport); err != nil {
			return false, err
		}
	}
	if remaining == 0 {
		s.remove(e)
	} else {
		s.arena.drop(e.versions[i].ref)
		e.versions = slices.Concat(e.versions[:i], e.versions[i+1:])
		s.resize(e)
	}
	s.reclaim()
	return true, nil
}

// LastRevision counts committed writes, not successful no-op retries.
func (s *Store) LastRevision() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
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
	delete(s.entries, e.key)
	s.orderBytes -= 4 + int64(len(e.key))
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
