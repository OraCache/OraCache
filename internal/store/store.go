package store

import (
	"container/list"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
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

type entry struct {
	key       string
	versions  []Version
	expiresAt int64 // Unix milliseconds. Used by master region only.
	size      int64
	elem      *list.Element
}

func (e *entry) latest() uint64 { return e.versions[len(e.versions)-1].Rev }

func (e *entry) computeSize() int64 {
	size := int64(keyOverhead + len(e.key))
	for _, v := range e.versions {
		size += int64(versionOverhead + len(v.Data))
	}
	return size
}

type Store struct {
	mu       sync.Mutex
	cfg      Config
	seq      uint64
	entries  map[string]*entry
	lru      *list.List
	used     int64
	reserved int64
}

func New(cfg Config) (*Store, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Store{
		cfg:     cfg,
		entries: make(map[string]*entry),
		lru:     list.New(),
	}, nil
}

func (s *Store) Config() Config { return s.cfg }

// Get returns a version and promotes the key in the LRU order.
func (s *Store) Get(key string, rev uint64) GetResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(key, rev, true)
}

// Peek is Get without the LRU promotion. Replicated state machines use it so
// that reads, which are served by one replica only, never change eviction order.
func (s *Store) Peek(key string, rev uint64) GetResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(key, rev, false)
}

func (s *Store) lookup(key string, rev uint64, touch bool) GetResult {
	e := s.entries[key]
	if e == nil {
		return GetResult{Status: GetMiss}
	}

	latest := e.latest()
	if rev == 0 {
		rev = latest
	}
	for _, v := range e.versions {
		if v.Rev == rev {
			if touch {
				s.lru.MoveToFront(e.elem)
			}

			return GetResult{Status: GetHit, Version: Version{Rev: v.Rev, Data: clone(v.Data)}, LatestRev: latest}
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
// The master StateMachine will use PutWithExpiration instead.
func (s *Store) Put(key string, data []byte, expectedRev *uint64) (PutResult, error) {
	return s.put(key, data, expectedRev, 0, nil)
}

// PutWithAdmission plans the write and its evictions before changing any state.
// After validation, admit receives evicted keys in LRU order, the written
// key's trimmed revisions, and the assigned revision. An error leaves values,
// revisions and LRU order unchanged. The callback runs under the store lock
// and must not call back into Store.
func (s *Store) PutWithAdmission(key string, data []byte, expectedRev *uint64, admit func(evicted []string, trimmed []uint64, rev uint64) error) (PutResult, error) {
	return s.put(key, data, expectedRev, 0, admission(admit))
}

// PutWithExpiration uses a replicated absolute deadline shared by all versions.
func (s *Store) PutWithExpiration(key string, data []byte, expectedRev *uint64, expiresAt int64) (PutResult, error) {
	return s.PutWithExpirationAndAdmission(key, data, expectedRev, expiresAt, nil)
}

// PutWithExpirationAndAdmission combines TTL with atomic admission of evictions and the write.
func (s *Store) PutWithExpirationAndAdmission(key string, data []byte, expectedRev *uint64, expiresAt int64, admit func(evicted []string, trimmed []uint64, rev uint64) error) (PutResult, error) {
	if expiresAt <= 0 {
		return PutResult{}, fmt.Errorf("store: expiration deadline must be positive")
	}
	return s.put(key, data, expectedRev, expiresAt, admission(admit))
}

// PutPlan describes a write before it commits. Evicted keys are in LRU order.
// OnImport lists additional evictions if the staged bucket is activated later.
type PutPlan struct {
	Rev      uint64
	Trimmed  []uint64
	Retained int
	Evicted  []string
	OnImport []string
}

// PutPlanned calls admit under the lock. The callback must treat the plan as
// read-only. A refusal leaves values, revision and LRU unchanged.
func (s *Store) PutPlanned(key string, data []byte, expectedRev *uint64, admit func(PutPlan) error) (PutResult, error) {
	return s.put(key, data, expectedRev, 0, admit)
}

func admission(admit func([]string, []uint64, uint64) error) func(PutPlan) error {
	if admit == nil {
		return nil
	}
	return func(p PutPlan) error { return admit(p.Evicted, p.Trimmed, p.Rev) }
}

func (s *Store) put(key string, data []byte, expectedRev *uint64, expiresAt int64, admit func(PutPlan) error) (PutResult, error) {
	// Even a single version must fit. A long key must not bypass MaxBytes.
	if len(data) > s.cfg.MaxValueBytes || int64(keyOverhead+len(key)+versionOverhead+len(data)) > s.cfg.MaxBytes {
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
	rev := s.seq + 1
	v := Version{Rev: rev, Data: clone(data)}
	next := &entry{key: key, expiresAt: expiresAt, size: int64(versionOverhead + len(v.Data))}
	used := s.used
	var retained []Version
	if e == nil {
		next.size += int64(keyOverhead + len(key))
	} else {
		next.expiresAt = max(next.expiresAt, e.expiresAt)
		retained = e.versions
		next.size += e.size
		used -= e.size
	}
	// Reuse the old sizes and copy the retained versions only once, after
	// both the version limit and memory pressure have been accounted for.
	dropOldest := func() {
		next.size -= int64(versionOverhead + len(retained[0].Data))
		retained = retained[1:]
	}
	if len(retained) == s.cfg.MaxVersions {
		dropOldest()
	}
	var victims []string
	oldest := s.lru.Back()
	for ; used+next.size > s.cfg.MaxBytes && oldest != nil; oldest = oldest.Prev() {
		victim := oldest.Value.(*entry)
		if victim == e {
			continue
		}
		victims = append(victims, victim.key)
		used -= victim.size
	}
	for used+next.size > s.cfg.MaxBytes && len(retained) > 0 {
		dropOldest()
	}
	if admit != nil {
		plan := PutPlan{
			Rev: rev, Retained: len(retained) + 1, Evicted: victims,
			OnImport: s.importVictims(used+next.size, oldest, lruChange{old: e, newest: key}),
		}
		if e != nil {
			for _, dropped := range e.versions[:len(e.versions)-len(retained)] {
				plan.Trimmed = append(plan.Trimmed, dropped.Rev)
			}
		}
		if err := admit(plan); err != nil {
			return PutResult{}, err
		}
	}

	for _, victim := range victims {
		s.remove(s.entries[victim])
	}
	if e != nil {
		s.remove(e)
	}
	next.versions = make([]Version, len(retained)+1)
	copy(next.versions, retained)
	next.versions[len(retained)] = v
	next.elem = s.lru.PushFront(next)
	s.entries[key] = next
	s.used += next.size
	s.seq = rev
	return PutResult{Status: PutOK, Rev: rev}, nil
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
		i = slices.IndexFunc(e.versions, func(v Version) bool { return v.Rev == rev })
		if i < 0 {
			return false, nil
		}
		if len(e.versions) > 1 {
			remaining = e.size - int64(versionOverhead+len(e.versions[i].Data))
		}
	}
	if admit != nil {
		onImport := s.importVictims(s.used-e.size+remaining, s.lru.Back(), lruChange{old: e, remaining: remaining})
		if err := admit(onImport); err != nil {
			return false, err
		}
	}
	if remaining == 0 {
		s.remove(e)
	} else {
		e.versions = append(e.versions[:i:i], e.versions[i+1:]...)
		s.resize(e)
	}
	return true, nil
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
	s.used -= e.size
	s.lru.Remove(e.elem)
	delete(s.entries, e.key)
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
