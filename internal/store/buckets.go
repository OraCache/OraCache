package store

import (
	"errors"
	"slices"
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
	s.reclaim()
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
	return s.importVictims(s.used, recency{}, lruChange{})
}

// Project one pending mutation without modifying the live LRU. A Put
// replaces the old entry and becomes newest. A version Delete keeps its
// position with a smaller size. Zero remaining bytes skips the old entry.
type lruChange struct {
	old       *entry
	remaining int64
	newest    string
}

func (s *Store) importVictims(used int64, oldest recency, change lruChange) []string {
	if used <= s.cfg.MaxBytes-s.reserved {
		return nil
	}
	var keys []string
	need := used - (s.cfg.MaxBytes - s.reserved)
	s.order.AscendGreaterOrEqual(oldest, func(it recency) bool {
		e := s.entries[it.key]
		if e.latestRev == 0 {
			return true
		}
		size := e.size
		if e == change.old {
			size = change.remaining
			if size == 0 {
				return true
			}
		}
		keys = append(keys, e.key)
		need -= size
		return need > 0
	})
	if need > 0 && change.newest != "" {
		keys = append(keys, change.newest)
	}
	return keys
}

func (s *Store) ActivateImport(b *Store) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evictTo(s.cfg.MaxBytes - b.used)
	// Reuse immutable sealed buffers, not segment IDs or live counters.
	// Pack the final open segment into our own arena to avoid sparse pages.
	adopted := make(map[*segment]*segment, len(b.arena.sealed))
	b.order.Ascend(func(it recency) bool {
		src := b.entries[it.key]
		e := &entry{key: it.key, size: src.size, maxVersion: src.maxVersion, latestRev: src.latestRev, expiresAt: it.expiresAt, versions: slices.Clone(src.versions)}
		for i, v := range e.versions {
			if old := v.ref.seg; old != b.arena.active {
				seg := adopted[old]
				if seg == nil {
					s.arena.nextID++
					seg = &segment{id: s.arena.nextID, buf: old.buf, used: old.used, live: old.live}
					adopted[old] = seg
					s.arena.sealed[seg] = struct{}{}
					s.arena.resident += int64(len(seg.buf))
				}
				e.versions[i].ref.seg = seg
				s.arena.track(e.versions[i].ref)
			} else {
				e.versions[i].ref = s.arena.addRaw(v.ref.record())
			}
		}
		s.insert(e)
		return true
	})
	s.reclaim()
	s.seq = max(s.seq, b.seq)
	s.used += b.used
	s.trimTombstones(nil)
	s.reserved = 0
}
