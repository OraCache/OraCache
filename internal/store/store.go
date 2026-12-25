package store

import (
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
	MaxVersions        int
	MaxBytes           int64
	MaxValueBytes      int
	StaleVersionPolicy StaleVersionPolicy `json:",omitempty"`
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
	if c.StaleVersionPolicy == "" {
		c.StaleVersionPolicy = RejectStale
	}
	return c
}

func (c Config) validate() error {
	switch {
	case c.StaleVersionPolicy != IgnoreStale && c.StaleVersionPolicy != RejectStale && c.StaleVersionPolicy != KeepHistory:
		return fmt.Errorf("store: unknown stale version policy %q", c.StaleVersionPolicy)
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
	Rev       uint64
	Data      []byte
	Timestamp *int64
}

type StaleVersionPolicy string

const (
	IgnoreStale StaleVersionPolicy = "IGNORE_STALE"
	RejectStale StaleVersionPolicy = "REJECT_STALE"
	KeepHistory StaleVersionPolicy = "KEEP_HISTORY"
)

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
	PutIgnored
	PutUnchanged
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
	maxVersion             *int64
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
	metadata  []byte
	rec       uint64
	key       string
	expiresAt int64
	latestRev uint64
}

func lessRecency(a, b recency) bool { return a.rec < b.rec }

const treeDegree = 32

// SingleVersionBytes is the minimum budget for a gateway write, including
// its source version and the per-key watermark.
func SingleVersionBytes(key string, data []byte) int64 {
	return unversionedBytes(key, data) + 2*timestampBytes
}

func unversionedBytes(key string, data []byte) int64 {
	return keyOverhead + int64(len(key)) + versionOverhead + int64(len(data))
}

func (e *entry) computeSize() int64 {
	size := int64(keyOverhead + len(e.key))
	if e.maxVersion != nil {
		size += timestampBytes
	}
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
	tombstones                    *btree.BTreeG[recency]
	tombstoneBytes, metadataBytes int64
	entries                       map[string]*entry
	order                         *btree.BTreeG[recency]
	clock                         uint64
	used                          int64
	orderBytes                    int64
	arena                         arena
	reserved                      int64
	deadlines                     *entry
}

func newState(cfg Config) state {
	return state{
		tombstones: btree.NewG(treeDegree, lessRecency),
		entries:    make(map[string]*entry),
		order:      btree.NewG(treeDegree, lessRecency),
		arena:      newArena(segmentSizeFor(cfg)),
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
	st.indexOrder(e)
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
	it, _ := st.order.Delete(recency{rec: e.rec})
	st.metadataBytes -= int64(len(it.metadata))
	if e.latestRev == 0 {
		st.tombstones.Delete(it)
		st.tombstoneBytes -= e.size
	}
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

func (s *Store) lookup(key string, rev uint64, touch, borrow bool) GetResult {
	e := s.entries[key]
	if e == nil || e.latestRev == 0 {
		return GetResult{Status: GetMiss}
	}
	latest := e.latestRev
	if rev == 0 {
		if len(e.versions) == 0 {
			return GetResult{Status: GetMiss, LatestRev: latest}
		}
		head := e.versions[len(e.versions)-1]
		if head.Timestamp == nil && head.Rev != latest || head.Timestamp != nil && *head.Timestamp != *e.maxVersion {
			return GetResult{Status: GetMiss, LatestRev: latest}
		}
		rev = head.Rev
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
			return GetResult{Status: GetHit, Version: Version{Rev: v.Rev, Data: data, Timestamp: copyTimestamp(v.Timestamp)}, LatestRev: latest}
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
	return s.PutPlanned(key, data, expectedRev, 0, nil)
}

// PutWithExpiration uses a replicated absolute deadline shared by all versions.
func (s *Store) PutWithExpiration(key string, data []byte, expectedRev *uint64, expiresAt int64) (PutResult, error) {
	if expiresAt <= 0 {
		return PutResult{}, fmt.Errorf("store: expiration deadline must be positive")
	}
	return s.PutPlanned(key, data, expectedRev, expiresAt, nil)
}

// PutPlan describes a write before it commits. Evicted keys are in LRU order.
// OnImport lists additional evictions if the staged bucket is activated later.
// PutBatchPlanned reports them once for the final LRU, separately from each plan.
type PutPlan struct {
	Timestamp *int64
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
func (s *Store) PutPlanned(key string, data []byte, expectedRev *uint64, deadline int64, admit func(PutPlan) error) (PutResult, error) {
	return s.putPlanned(key, data, expectedRev, nil, false, deadline, admit)
}

func (s *Store) PutVersioned(key string, data []byte, expectedRev *uint64, timestamp *int64) (PutResult, error) {
	return s.PutVersionedPlanned(key, data, expectedRev, timestamp, 0, nil)
}

func (s *Store) PutVersionedPlanned(key string, data []byte, expectedRev *uint64, timestamp *int64, deadline int64, admit func(PutPlan) error) (PutResult, error) {
	return s.putPlanned(key, data, expectedRev, timestamp, true, deadline, admit)
}

func (s *Store) putPlanned(key string, data []byte, expectedRev *uint64, timestamp *int64, versioned bool, deadline int64, admit func(PutPlan) error) (PutResult, error) {
	if deadline < 0 {
		return PutResult{}, fmt.Errorf("store: invalid expiration deadline")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(key, data, expectedRev, timestamp, versioned, deadline, admit, nil)
}

func (s *Store) putLocked(key string, data []byte, expectedRev *uint64, timestamp *int64, versioned bool, expiresAt int64, admit func(PutPlan) error, saveForBatch func(*entry)) (PutResult, error) {
	// Even a single version must fit. A long key must not bypass MaxBytes.
	if len(data) > s.cfg.MaxValueBytes || int64(len(key))+int64(len(data))+recordHeader > maxRecord || unversionedBytes(key, data) > s.cfg.MaxBytes {
		return PutResult{Status: PutTooLarge}, nil
	}

	e := s.entries[key]
	var latest uint64
	var watermark *int64
	if e != nil {
		latest = e.latestRev
		watermark = e.maxVersion
	}
	if expectedRev != nil && *expectedRev != latest {
		return PutResult{Status: PutConflict, Rev: latest}, nil
	}
	// Assign at apply from replicated state, never from a leader's wall clock.
	// Only the unversioned Store API may start a key without metadata.
	if s.cfg.StaleVersionPolicy == IgnoreStale || timestamp == nil && (versioned || watermark != nil) {
		assigned := int64(1)
		if watermark != nil {
			if *watermark == math.MaxInt64 {
				return PutResult{PutConflict, latest}, nil
			}
			assigned = *watermark + 1
		}
		timestamp = &assigned
	} else if timestamp != nil {
		if result, done := s.checkVersion(e, data, *timestamp); done {
			return result, nil
		}
		timestamp = copyTimestamp(timestamp)
	}
	watermark = maxTimestamp(watermark, timestamp)
	if s.seq == math.MaxUint64 {
		return PutResult{}, ErrRevisionsExhausted
	}
	rev := s.seq + 1
	size := versionSize(len(data), timestamp)
	if watermark != nil && (e == nil || e.maxVersion == nil) {
		size += timestampBytes
	}
	used := s.used
	var old []stored
	if e == nil {
		size += int64(keyOverhead + len(key))
	} else {
		expiresAt = max(expiresAt, e.expiresAt)
		old = e.versions
		size += e.size
		if e.latestRev != 0 {
			used -= e.size
		}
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
			if victim != e && victim.latestRev != 0 {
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
	if size > s.cfg.MaxBytes {
		return PutResult{Status: PutTooLarge}, nil
	}
	pos := len(old)
	for timestamp != nil && pos > 0 && old[pos-1].Timestamp != nil && *old[pos-1].Timestamp > *timestamp {
		pos--
	}
	if pos < first {
		return PutResult{PutIgnored, latest}, nil
	}
	retained := len(old) - first + 1
	if admit != nil {
		plan := PutPlan{Timestamp: copyTimestamp(timestamp), Rev: rev, ExpiresAt: expiresAt, Retained: retained, Evicted: victims}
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
		s.evict(s.entries[key])
	}
	if saveForBatch != nil && e != nil {
		saveForBatch(e)
	}
	if e == nil {
		e = &entry{key: key}
	} else {
		s.unlink(e)
	}
	s.dropVersions(old[:first])
	e.versions = make([]stored, retained)
	copy(e.versions, old[first:pos])
	copy(e.versions[pos-first+1:], old[pos:])
	e.versions[pos-first] = stored{Rev: rev, ref: s.arena.add(key, rev, data), Timestamp: timestamp}
	e.latestRev, e.expiresAt, e.maxVersion = rev, expiresAt, watermark
	if e.rec == 0 {
		s.insert(e)
	} else {
		s.linkNewest(e)
	}
	s.used = used + size
	e.size = size
	s.seq = rev
	s.trimTombstones(saveForBatch)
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
	if e == nil || e.latestRev == 0 {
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
		s.remember(e.key, e.maxVersion)
	} else {
		s.arena.drop(e.versions[i].ref)
		e.versions = slices.Concat(e.versions[:i], e.versions[i+1:])
		s.resize(e)
		if e.maxVersion != nil {
			s.indexOrder(e)
		}
	}
	s.reclaim()
	return true, nil
}

func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{Keys: len(s.entries) - s.tombstones.Len(), Bytes: s.used + s.tombstoneBytes}
}

func (s *Store) resize(e *entry) {
	size := e.computeSize()
	s.used += size - e.size
	e.size = size
}

func (s *Store) evict(e *entry) {
	// A tombstone rejects versions through its bound. Unlike Delete, TTL
	// and LRU allow refilling the same live value, but never an older one.
	bound := e.maxVersion
	if bound != nil && s.cfg.StaleVersionPolicy != IgnoreStale && len(e.versions) != 0 {
		head := e.versions[len(e.versions)-1].Timestamp
		if head != nil && *head == *bound {
			bound = nil
			if *head != math.MinInt64 {
				bound = new(*head - 1)
			}
		}
	}
	s.remove(e)
	s.remember(e.key, bound)
}

func (s *Store) remove(e *entry) {
	s.dropVersions(e.versions)
	if e.latestRev != 0 {
		s.used -= e.size
	}
	s.unlink(e)
	delete(s.entries, e.key)
	s.orderBytes -= 4 + int64(len(e.key))
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
