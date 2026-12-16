package store

import "errors"

var ErrNoSpace = errors.New("store: insufficient space for bucket")

// Subset preserves relative LRU order, the revision floor and immutable payloads.
func (s *Store) Subset(keep func(string) bool) *Store {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, _ := New(s.cfg)
	b.seq = s.seq
	for el := s.lru.Front(); el != nil; el = el.Next() {
		e := el.Value.(*entry)
		if !keep(e.key) {
			continue
		}
		item := &entry{key: e.key, versions: e.versions[:len(e.versions):len(e.versions)]}
		item.elem = b.lru.PushBack(item)
		b.entries[e.key] = item
		b.resize(item)
	}
	return b
}

func (s *Store) RemoveSubset(match func(string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, e := range s.entries {
		if match(key) {
			s.remove(e)
		}
	}
}

// ReserveImport makes ACTIVATE infallible even when writes to other buckets
// arrive after the final IMPORT. Only one transfer is in progress per group.
// The caller exclusively owns the staging store until activation or discard.
func (s *Store) ReserveImport(b *Store) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b == nil {
		s.reserved = 0
		return nil
	}
	if b.cfg != s.cfg || b.used > s.cfg.MaxBytes-s.used {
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

func (s *Store) ActivateImport(b *Store) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for el := b.lru.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*entry)
		e.elem = s.lru.PushFront(e)
		s.entries[e.key] = e
	}
	s.seq = max(s.seq, b.seq)
	s.used += b.used
	s.reserved = 0
}
