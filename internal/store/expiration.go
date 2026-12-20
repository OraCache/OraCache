package store

import (
	"fmt"
	"math/rand/v2"
)

// The deadline index is a treap in LRU order. Random priorities only balance
// the tree; replicas always select the same oldest expired keys.
func (e *entry) refresh() *entry {
	e.minDeadline = e.expiresAt
	if e.older != nil {
		e.minDeadline = min(e.minDeadline, e.older.minDeadline)
	}
	if e.newer != nil {
		e.minDeadline = min(e.minDeadline, e.newer.minDeadline)
	}
	return e
}

func joinDeadlines(older, newer *entry) *entry {
	if older == nil {
		return newer
	}
	if newer == nil {
		return older
	}
	if older.priority > newer.priority {
		older.newer = joinDeadlines(older.newer, newer)
		return older.refresh()
	}
	newer.older = joinDeadlines(older, newer.older)
	return newer.refresh()
}

func (e *entry) without(target *entry) *entry {
	if e == target {
		return joinDeadlines(e.older, e.newer)
	}
	if target.recency < e.recency {
		e.older = e.older.without(target)
	} else {
		e.newer = e.newer.without(target)
	}
	return e.refresh()
}

func (s *Store) indexDeadline(e *entry) {
	if e.expiresAt <= 0 {
		return
	}
	s.clock++
	e.recency, e.priority = s.clock, rand.Uint64()
	e.older, e.newer, e.minDeadline = nil, nil, e.expiresAt
	s.deadlines = joinDeadlines(s.deadlines, e)
}

func (s *Store) rebuildDeadlines() {
	s.deadlines, s.clock = nil, 0
	for el := s.lru.Back(); el != nil; el = el.Prev() {
		s.indexDeadline(el.Value.(*entry))
	}
}

func (s *Store) promote(e *entry, deadline int64) {
	if e.expiresAt > 0 {
		s.deadlines = s.deadlines.without(e)
	}
	e.expiresAt = max(e.expiresAt, deadline)
	s.lru.MoveToFront(e.elem)
	s.indexDeadline(e)
}

func (e *entry) expired(cutoff int64, limit int, keys []string) []string {
	if e == nil || e.minDeadline > cutoff || len(keys) == limit {
		return keys
	}
	keys = e.older.expired(cutoff, limit, keys)
	if len(keys) < limit && e.expiresAt <= cutoff {
		keys = append(keys, e.key)
	}
	return e.newer.expired(cutoff, limit, keys)
}

// Expire removes at most limit keys whose shared deadlines are <= cutoff.
// Removing a key removes all its versions.
func (s *Store) Expire(cutoff int64, limit int) ([]string, error) {
	return s.ExpireWithAdmission(cutoff, limit, nil)
}

// ExpireWithAdmission selects expired keys before changing the store.
// If admit fails, the store remains unchanged.
// The callback runs under the store lock and must not call Store methods
// or modify the supplied key slice.
func (s *Store) ExpireWithAdmission(cutoff int64, limit int, admit func([]string) error) ([]string, error) {
	if cutoff <= 0 {
		return nil, fmt.Errorf("store: expiration cutoff must be positive")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("store: expiration limit must be positive")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	expired := s.deadlines.expired(cutoff, limit, nil)

	if len(expired) == 0 {
		return nil, nil
	}

	if admit != nil {
		if err := admit(expired); err != nil {
			return nil, err
		}
	}

	for _, key := range expired {
		s.remove(s.entries[key])
	}
	return expired, nil
}
