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
	key      string
	versions []Version
	size     int64
	elem     *list.Element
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
	switch {
	case cfg.MaxVersions < 1:
		return nil, fmt.Errorf("store: MaxVersions must be >= 1, got %d", cfg.MaxVersions)
	case cfg.MaxValueBytes < 1:
		return nil, fmt.Errorf("store: MaxValueBytes must be >= 1, got %d", cfg.MaxValueBytes)
	case cfg.MaxBytes < int64(keyOverhead+versionOverhead+cfg.MaxValueBytes):

		return nil, fmt.Errorf("store: MaxBytes %d is too small for a %d-byte value", cfg.MaxBytes, cfg.MaxValueBytes)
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
	if touch {
		s.lru.MoveToFront(e.elem)
	}
	latest := e.latest()
	if rev == 0 {
		rev = latest
	}
	for _, v := range e.versions {
		if v.Rev == rev {
			return GetResult{Status: GetHit, Version: Version{Rev: v.Rev, Data: clone(v.Data)}, LatestRev: latest}
		}
	}
	return GetResult{Status: GetVersionNotFound, LatestRev: latest}
}

func (s *Store) Put(key string, data []byte, expectedRev *uint64) (PutResult, error) {
	return s.PutWithAdmission(key, data, expectedRev, nil)
}

// PutWithAdmission plans the write and its evictions before changing any state.
// After validation, admit is called once with the evicted keys in LRU order,
// followed by the written key. An error leaves values, revisions and
// LRU order unchanged. The callback runs under the store lock and must not call
// back into Store. After admission the write cannot fail.
func (s *Store) PutWithAdmission(key string, data []byte, expectedRev *uint64, admit func([]string) error) (PutResult, error) {
	return s.PutPlanned(key, data, expectedRev, 0, func(keys []string, _ int) error {
		if admit != nil {
			return admit(keys)
		}
		return nil
	})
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
	next := &entry{key: key}
	used := s.used + s.reserved
	if e != nil {
		next.versions = append(next.versions, e.versions...)
		used -= e.size
	}
	next.versions = append(next.versions, Version{Rev: rev, Data: clone(data)})
	if extra := len(next.versions) - s.cfg.MaxVersions; extra > 0 {
		next.versions = append([]Version(nil), next.versions[extra:]...)
	}
	used += next.computeSize()
	var victims []*entry
	for el := s.lru.Back(); used > s.cfg.MaxBytes && el != nil; el = el.Prev() {
		victim := el.Value.(*entry)
		if victim == e {
			continue
		}
		victims = append(victims, victim)
		used -= victim.size
	}
	for used > s.cfg.MaxBytes && len(next.versions) > 1 {
		used -= int64(versionOverhead + len(next.versions[0].Data))
		next.versions = append([]Version(nil), next.versions[1:]...)
	}
	if s.reserved > 0 && used > s.cfg.MaxBytes {
		return PutResult{}, ErrNoSpace
	}
	if admit != nil {
		keys := make([]string, 0, len(victims)+1)
		for _, victim := range victims {
			keys = append(keys, victim.key)
		}
		if err := admit(append(keys, key), len(next.versions)); err != nil {
			return PutResult{}, err
		}
	}

	for _, victim := range victims {
		s.remove(victim)
	}
	if e != nil {
		s.remove(e)
	}
	next.elem = s.lru.PushFront(next)
	s.entries[key] = next
	s.resize(next)
	s.seq = rev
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
		keep.versions = append([]Version(nil), keep.versions[1:]...)
		s.resize(keep)
	}
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }
