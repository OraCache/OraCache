package store

import (
	"container/list"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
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

type entry struct {
	key        string
	versions   []Version
	maxVersion *int64
	size       int64
	elem       *list.Element
}

func (e *entry) latest() uint64 {
	var latest uint64
	for _, version := range e.versions {
		latest = max(latest, version.Rev)
	}
	return latest
}

func newer(candidate, other Version) bool {
	if candidate.Timestamp != nil && other.Timestamp != nil {
		return *candidate.Timestamp > *other.Timestamp
	}
	if candidate.Timestamp != nil || other.Timestamp != nil {
		return candidate.Timestamp != nil
	}
	return candidate.Rev > other.Rev
}

func (e *entry) dropOldest() {
	e.versions = slices.Delete(e.versions, 0, 1)
}

func (e *entry) insert(version Version) {
	index := sort.Search(len(e.versions), func(index int) bool {
		return newer(e.versions[index], version)
	})
	e.versions = slices.Insert(e.versions, index, version)
}

func (e *entry) computeSize() int64 {
	size := int64(keyOverhead + len(e.key))
	if e.maxVersion != nil {
		size += 8
	}
	for _, v := range e.versions {
		size += v.size()
	}
	return size
}

type Store struct {
	mu             sync.Mutex
	cfg            Config
	seq            uint64
	entries        map[string]*entry
	lru            *list.List
	used           int64
	tombstones     map[string]*list.Element
	tombstoneOrder *list.List
	tombstoneBytes int64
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
	case cfg.StaleVersionPolicy != IgnoreStale && cfg.StaleVersionPolicy != RejectStale && cfg.StaleVersionPolicy != KeepHistory:
		return nil, fmt.Errorf("store: unknown stale version policy %q", cfg.StaleVersionPolicy)
	}
	return &Store{
		cfg:            cfg,
		entries:        make(map[string]*entry),
		lru:            list.New(),
		tombstones:     make(map[string]*list.Element),
		tombstoneOrder: list.New(),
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
	if touch {
		s.lru.MoveToFront(e.elem)
	}
	latest := e.latest()
	if rev == 0 {
		rev = e.versions[len(e.versions)-1].Rev
	}
	for _, v := range e.versions {
		if v.Rev == rev {
			return GetResult{Status: GetHit, Version: copyVersion(v), LatestRev: latest}
		}
	}
	return GetResult{Status: GetVersionNotFound, LatestRev: latest}
}

func (s *Store) Put(key string, data []byte, expectedRev *uint64) (PutResult, error) {
	return s.PutVersioned(key, data, expectedRev, nil)
}

func (s *Store) PutVersioned(key string, data []byte, expectedRev *uint64, timestamp *int64) (PutResult, error) {
	if len(data) > s.cfg.MaxValueBytes {
		return PutResult{Status: PutTooLarge}, nil
	}
	assignVersion := s.cfg.StaleVersionPolicy == IgnoreStale
	if (assignVersion || timestamp != nil) && entrySize(key, Version{Data: data, Timestamp: new(int64)}) > s.cfg.MaxBytes {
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
	maxVersion := s.maxVersion(key, e)
	if assignVersion {
		assigned := int64(1)
		if maxVersion != nil {
			if *maxVersion == math.MaxInt64 {
				return PutResult{Status: PutConflict, Rev: latest}, nil
			}
			assigned = *maxVersion + 1
		}
		timestamp, maxVersion = &assigned, &assigned
	} else if timestamp != nil {
		if outcome, done := s.checkVersion(key, e, data, *timestamp, maxVersion, latest); done {
			return outcome, nil
		}
		maxVersion = maxTimestamp(maxVersion, timestamp)
	}
	if s.seq == math.MaxUint64 {
		return PutResult{}, ErrRevisionsExhausted
	}
	s.seq++
	rev := s.seq

	if e == nil {
		e = &entry{key: key}
		s.forget(key)
		e.elem = s.lru.PushFront(e)
		s.entries[key] = e
	} else {
		s.lru.MoveToFront(e.elem)
	}
	e.maxVersion = copyTimestamp(maxVersion)
	e.insert(copyVersion(Version{Rev: rev, Data: data, Timestamp: timestamp}))
	if len(e.versions) > s.cfg.MaxVersions {
		e.dropOldest()
	}
	s.resize(e)
	s.evict(e)
	s.trimTombstones()
	return PutResult{Status: PutOK, Rev: rev}, nil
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
		s.trimTombstones()
		return true
	}
	for i, v := range e.versions {
		if v.Rev == rev {
			e.versions = append(e.versions[:i:i], e.versions[i+1:]...)
			if len(e.versions) == 0 {
				s.remove(e)
				s.trimTombstones()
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
	return Stats{Keys: len(s.entries), Bytes: s.used + s.tombstoneBytes}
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
	s.remember(e.key, e.maxVersion)
}

func (s *Store) evict(keep *entry) {
	for s.used > s.cfg.MaxBytes {
		oldest := s.lru.Back().Value.(*entry)
		if oldest != keep {
			s.remove(oldest)
			continue
		}
		if len(keep.versions) == 1 {
			return
		}
		keep.dropOldest()
		s.resize(keep)
	}
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
