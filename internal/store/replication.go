package store

import (
	"fmt"
	"slices"
)

// ReplicaChange contains the result assigned by the writer, including how
// many versions survived a Put. Delete with revision zero removes the key.
type ReplicaChange struct {
	Key       string
	Version   Version
	Retained  uint32
	ExpiresAt int64
	Delete    bool
}

// apply works on a private version list. Drop trimmed payload references even
// if the backing array is kept for another write to the same hot key.
func (c ReplicaChange) apply(versions []Version, cfg Config) ([]Version, error) {
	v := c.Version
	if c.Delete {
		if len(versions) == 0 {
			return nil, fmt.Errorf("store: missing replica key")
		}
		if v.Rev == 0 {
			return nil, nil
		}
		i := slices.IndexFunc(versions, func(old Version) bool { return old.Rev == v.Rev })
		if i < 0 {
			return nil, fmt.Errorf("store: missing replica revision")
		}
		return slices.Delete(versions, i, i+1), nil
	}
	keep := int(c.Retained)
	if v.Rev == 0 || len(v.Data) > cfg.MaxValueBytes || keep < 1 || keep > cfg.MaxVersions ||
		keep > len(versions)+1 || len(versions) > 0 && v.Rev <= versions[len(versions)-1].Rev {
		return nil, fmt.Errorf("store: invalid replica version")
	}
	versions = slices.Delete(versions, 0, len(versions)+1-keep)
	v.Data = clone(v.Data)
	return append(versions, v), nil
}

// ApplyReplicaBatch stages only touched keys. A transient version can exceed
// the budget if another bucket has already used the space freed by a later
// eviction in this batch. Check the final footprint before publishing anything.
func (s *Store) ApplyReplicaBatch(changes []ReplicaChange) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := make(map[string][]Version)
	used, seq := s.used+s.reserved, s.seq
	for _, c := range changes {
		if c.Key == "" {
			return fmt.Errorf("store: empty replica key")
		}
		versions, seen := next[c.Key]
		if !seen {
			if old := s.entries[c.Key]; old != nil {
				// Payloads are immutable. Detach the slice before deleting a version.
				versions = slices.Clone(old.versions)
				used -= old.size
			}
		}
		versions, err := c.apply(versions, s.cfg)
		if err != nil {
			return err
		}
		seq = max(seq, c.Version.Rev)
		next[c.Key] = versions
	}
	for key, versions := range next {
		if len(versions) > 0 {
			used += (&entry{key: key, versions: versions}).computeSize()
		}
	}
	if used > s.cfg.MaxBytes {
		return ErrNoSpace
	}

	// Follow log order, including repeated writes, to keep the LRU deterministic.
	for _, c := range changes {
		e := s.entries[c.Key]
		if versions, ok := next[c.Key]; ok {
			delete(next, c.Key)
			if len(versions) == 0 {
				if e != nil {
					s.remove(e)
				}
				continue
			}
			if e == nil {
				e = &entry{key: c.Key}
				e.elem = s.lru.PushFront(e)
				s.entries[c.Key] = e
			}
			e.versions = versions
			s.resize(e)
		}
		if !c.Delete && e != nil {
			e.expiresAt = c.ExpiresAt
			s.lru.MoveToFront(e.elem)
		}
	}
	s.seq = seq
	return nil
}

// PutReplicated applies a source-assigned version. The source sends evictions
// separately, because its LRU also accounts for reads.
func (s *Store) PutReplicated(key string, version Version) error {
	if key == "" || len(version.Data) > s.cfg.MaxValueBytes {
		return fmt.Errorf("store: invalid replicated key or value size")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if version.Rev <= s.seq {
		return fmt.Errorf("store: replicated revision %d must follow %d", version.Rev, s.seq)
	}
	e := s.entries[key]
	if e == nil {
		e = &entry{key: key}
		e.elem = s.lru.PushFront(e)
		s.entries[key] = e
	} else {
		s.lru.MoveToFront(e.elem)
	}
	version.Data = clone(version.Data)
	e.versions = append(e.versions, version)
	if extra := len(e.versions) - s.cfg.MaxVersions; extra > 0 {
		e.versions = append([]Version(nil), e.versions[extra:]...)
	}
	s.resize(e)
	s.seq = version.Rev
	return nil
}

func (s *Store) Versions(key string) []Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Version
	if e := s.entries[key]; e != nil {
		for _, v := range e.versions {
			out = append(out, Version{Rev: v.Rev, Data: clone(v.Data)})
		}
	}
	return out
}

func (s *Store) ReplaceVersions(key string, versions []Version) error {
	if key == "" || len(versions) > s.cfg.MaxVersions {
		return fmt.Errorf("store: invalid replacement key or version count")
	}
	var prev uint64
	e := &entry{key: key}
	for _, v := range versions {
		if v.Rev <= prev || len(v.Data) > s.cfg.MaxValueBytes {
			return fmt.Errorf("store: invalid replacement version")
		}
		prev = v.Rev
		e.versions = append(e.versions, Version{Rev: v.Rev, Data: clone(v.Data)})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.entries[key]; old != nil {
		s.remove(old)
	}
	if len(versions) == 0 {
		return nil
	}
	e.elem = s.lru.PushFront(e)
	s.entries[key] = e
	s.resize(e)
	if prev > s.seq {
		s.seq = prev
	}
	return nil
}
