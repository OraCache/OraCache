package store

import (
	"container/list"
	"errors"
)

var ErrNoSpace = errors.New("store: insufficient space for bucket")

func (s *Store) RemoveSubset(match func(string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, e := range s.entries {
		if match(key) {
			s.remove(e)
		}
	}
}

// The staging store is separate from the live LRU. The master uses its
// size to predict evictions at ACTIVATE. A replica cannot evict on its own
// and must preserve enough free space when applying replication batches.
func (s *Store) ReserveImport(b *Store, allowEviction bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b == nil {
		s.reserved = 0
		return nil
	}
	if b.cfg != s.cfg || b.used > s.cfg.MaxBytes || !allowEviction && b.used > s.cfg.MaxBytes-s.used {
		return ErrNoSpace
	}
	for key := range b.entries {
		if s.entries[key] != nil {
			return errors.New("store: overlapping import")
		}
	}
	s.reserved = b.used
	return nil
}

// ImportVictims returns the LRU prefix that activation would remove now.
func (s *Store) ImportVictims() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.importVictims(s.used, s.lru.Back(), lruChange{})
}

// Project one pending mutation without modifying the live list. A Put
// replaces the old entry and becomes newest. A version Delete keeps its
// position with a smaller size. Zero remaining bytes skips the old entry.
type lruChange struct {
	old       *entry
	remaining int64
	newest    string
}

func (s *Store) importVictims(used int64, oldest *list.Element, change lruChange) []string {
	if s.reserved == 0 {
		return nil
	}
	var keys []string
	need := used - (s.cfg.MaxBytes - s.reserved)
	for el := oldest; need > 0 && el != nil; el = el.Prev() {
		e := el.Value.(*entry)
		size := e.size
		if e == change.old {
			size = change.remaining
			if size == 0 {
				continue
			}
		}
		keys = append(keys, e.key)
		need -= size
	}
	if need > 0 && change.newest != "" {
		keys = append(keys, change.newest)
	}
	return keys
}

func (s *Store) ActivateImport(b *Store) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.used > s.cfg.MaxBytes-b.used {
		s.remove(s.lru.Back().Value.(*entry))
	}
	for el := b.lru.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*entry)
		e.elem = s.lru.PushFront(e)
		s.entries[e.key] = e
	}
	s.seq = max(s.seq, b.seq)
	s.used += b.used
	s.reserved = 0
}
