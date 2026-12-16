package store

import (
	"container/list"
	"errors"
	"fmt"
	"math"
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
	return s.put(key, data, expectedRev, 0, admit)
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
	return s.put(key, data, expectedRev, expiresAt, admit)
}

// Revision includes revisions whose values have already been deleted or evicted.
func (s *Store) Revision() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}

// PutPlanned supplies the retained version count and evictions for replication.
// A failed admission changes neither the store nor its revision.
func (s *Store) PutPlanned(key string, data []byte, expectedRev *uint64, floor uint64, admit func([]string, int) error) (PutResult, error) {
	return s.planPut(key, data, expectedRev, 0, floor, nil, admit)
}

func (s *Store) put(key string, data []byte, expectedRev *uint64, expiresAt int64, admit func(evicted []string, trimmed []uint64, rev uint64) error) (PutResult, error) {
	return s.planPut(key, data, expectedRev, expiresAt, 0, admit, nil)
}

func (s *Store) planPut(key string, data []byte, expectedRev *uint64, expiresAt int64, floor uint64, admit func([]string, []uint64, uint64) error, plan func([]string, int) error) (PutResult, error) {
	if len(data) > s.cfg.MaxValueBytes {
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
	if max(s.seq, floor) == math.MaxUint64 {
		return PutResult{}, ErrRevisionsExhausted
	}

	rev := max(s.seq, floor) + 1
	if plan != nil {
		admit = func(evicted []string, trimmed []uint64, _ uint64) error {
			count := 1
			if e != nil {
				count += len(e.versions) - len(trimmed)
			}
			return plan(append(evicted, key), count)
		}
	}
	if err := s.putVersion(key, Version{Rev: rev, Data: data}, expiresAt, admit); err != nil {
		return PutResult{}, err
	}
	return PutResult{Status: PutOK, Rev: rev}, nil
}

// putVersion plans and applies an assigned revision while the caller holds s.mu.
func (s *Store) putVersion(key string, version Version, expiresAt int64, admit func([]string, []uint64, uint64) error) error {
	old := s.entries[key]
	next := &entry{key: key, expiresAt: expiresAt}
	used := s.used + s.reserved
	if old != nil {
		next.expiresAt = max(next.expiresAt, old.expiresAt)
		next.versions = make([]Version, len(old.versions), len(old.versions)+1)
		copy(next.versions, old.versions)
		used -= old.size
	}
	next.versions = append(next.versions, version)
	first := max(0, len(next.versions)-s.cfg.MaxVersions)
	used += int64(keyOverhead + len(key))
	for _, v := range next.versions[first:] {
		used += int64(versionOverhead + len(v.Data))
	}

	var victims []*entry
	for el := s.lru.Back(); used > s.cfg.MaxBytes && el != nil; el = el.Prev() {
		victim := el.Value.(*entry)
		if victim == old {
			continue
		}
		victims = append(victims, victim)
		used -= victim.size
	}
	for used > s.cfg.MaxBytes && first < len(next.versions)-1 {
		used -= int64(versionOverhead + len(next.versions[first].Data))
		first++
	}

	if s.reserved > 0 && used > s.cfg.MaxBytes {
		return ErrNoSpace
	}
	if admit != nil {
		evicted := make([]string, len(victims))
		for i, victim := range victims {
			evicted[i] = victim.key
		}
		trimmed := make([]uint64, first)
		for i, v := range next.versions[:first] {
			trimmed[i] = v.Rev
		}
		if err := admit(evicted, trimmed, version.Rev); err != nil {
			return err
		}
	}

	if first > 0 {
		next.versions = append([]Version(nil), next.versions[first:]...)
	}
	next.versions[len(next.versions)-1].Data = clone(version.Data)
	for _, victim := range victims {
		s.remove(victim)
	}
	if old != nil {
		s.remove(old)
	}
	next.elem = s.lru.PushFront(next)
	s.entries[key] = next
	s.resize(next)
	s.seq = version.Rev
	return nil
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
		return true
	}
	for i, v := range e.versions {
		if v.Rev == rev {
			e.versions = append(e.versions[:i:i], e.versions[i+1:]...)
			if len(e.versions) == 0 {
				s.remove(e)
			} else {
				s.resize(e)
			}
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
	s.used -= e.size
	s.lru.Remove(e.elem)
	delete(s.entries, e.key)
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
