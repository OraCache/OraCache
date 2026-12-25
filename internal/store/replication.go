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
	if c.ExpiresAt < 0 || v.Rev == 0 || recordSize(c.Key, v.Data, v.SourceVersion) > maxRecord || len(v.Data) > cfg.MaxValueBytes || keep < 1 || keep > cfg.MaxVersions ||
		keep > len(versions)+1 || len(versions) > 0 && v.Rev <= versions[len(versions)-1].Rev {
		return nil, fmt.Errorf("store: invalid replica version")
	}
	versions = slices.Delete(versions, 0, len(versions)+1-keep)
	return append(versions, v), nil
}

// ApplyReplicaBatch stages only touched keys. A transient version can exceed
// the budget if another bucket has already used the space freed by a later
// eviction in this batch. Check the final footprint before publishing anything.
func (s *Store) ApplyReplicaBatch(changes []ReplicaChange) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	type pending struct {
		versions  []Version
		latestRev uint64
		removed   bool
	}
	next := make(map[string]pending)
	used, seq := s.used+s.reserved, s.seq
	for _, c := range changes {
		if c.Key == "" {
			return fmt.Errorf("store: empty replica key")
		}
		p, seen := next[c.Key]
		versions := p.versions
		if !seen {
			if old := s.entries[c.Key]; old != nil {
				// Payloads are immutable. Detach the slice before deleting a version.
				versions = make([]Version, len(old.versions))
				for i, v := range old.versions {
					versions[i] = Version{Rev: v.Rev, Data: v.ref.data(), SourceVersion: v.ref.sourceVersion()}
				}
				p.latestRev = old.latestRev
				used -= old.size
			}
		}
		if c.Delete && p.latestRev == 0 {
			return fmt.Errorf("store: missing replica key")
		}
		if !c.Delete {
			if c.Version.Rev <= p.latestRev {
				return fmt.Errorf("store: invalid replica version")
			}
			p.latestRev = c.Version.Rev
		} else if c.Version.Rev == 0 {
			p.latestRev = 0
			p.removed = true
		}
		versions, err := c.apply(versions, s.cfg)
		if err != nil {
			return err
		}
		seq = max(seq, c.Version.Rev)
		next[c.Key] = pending{versions, p.latestRev, p.removed}
	}
	for key, p := range next {
		versions := p.versions
		if p.latestRev != 0 {
			used += int64(keyOverhead + len(key))
			for _, v := range versions {
				used += versionOverhead + payloadSize(v.Data, v.SourceVersion)
			}
		}
	}
	if used > s.cfg.MaxBytes {
		return ErrNoSpace
	}

	// Follow log order, including repeated writes, to keep the LRU deterministic.
	for _, c := range changes {
		e := s.entries[c.Key]
		if p, ok := next[c.Key]; ok {
			delete(next, c.Key)
			if e != nil && p.removed {
				s.remove(e)
				e = nil
			}
			versions := p.versions
			if p.latestRev == 0 {
				continue
			}
			if e == nil {
				e = &entry{key: c.Key}
				s.insert(e)
			} else {
				s.dropVersions(e.versions)
			}
			e.latestRev = p.latestRev
			e.versions = s.storeVersions(c.Key, versions)
			s.resize(e)
		}
		if !c.Delete && e != nil {
			s.unlink(e)
			e.expiresAt = c.ExpiresAt
			s.linkNewest(e)
		}
	}
	s.seq = seq
	s.reclaim()
	return nil
}

// PutReplicated applies a source-assigned version. The source sends evictions
// separately, because its LRU also accounts for reads.
func (s *Store) PutReplicated(key string, version Version) error {
	if key == "" || recordSize(key, version.Data, version.SourceVersion) > maxRecord || len(version.Data) > s.cfg.MaxValueBytes {
		return fmt.Errorf("store: invalid replicated key or value size")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if version.Rev <= s.seq {
		return fmt.Errorf("store: replicated revision %d must follow %d", version.Rev, s.seq)
	}
	e := s.entries[key]
	if e == nil {
		e = &entry{key: key, latestRev: version.Rev}
		s.insert(e)
	} else {
		s.unlink(e)
		e.latestRev = version.Rev
		s.linkNewest(e)
	}
	if len(e.versions) == s.cfg.MaxVersions {
		s.arena.drop(e.versions[0].ref)
		e.versions = e.versions[1:]
	}
	e.versions = append(slices.Clip(e.versions), stored{Rev: version.Rev, ref: s.arena.add(key, version.Rev, version.Data, version.SourceVersion)})
	s.resize(e)
	s.seq = version.Rev
	s.reclaim()
	return nil
}

func (s *Store) Versions(key string) []Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Version
	if e := s.entries[key]; e != nil {
		for _, v := range e.versions {
			out = append(out, Version{Rev: v.Rev, Data: clone(v.ref.data()), SourceVersion: v.ref.sourceVersion()})
		}
	}
	return out
}

func (s *Store) ReplaceVersions(key string, versions []Version) error {
	if key == "" || len(versions) > s.cfg.MaxVersions {
		return fmt.Errorf("store: invalid replacement key or version count")
	}
	var prev uint64

	for _, v := range versions {
		if v.Rev <= prev || len(v.Data) > s.cfg.MaxValueBytes || recordSize(key, v.Data, v.SourceVersion) > maxRecord {
			return fmt.Errorf("store: invalid replacement version")
		}
		prev = v.Rev

	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.entries[key]; old != nil {
		s.remove(old)
	}
	if len(versions) == 0 {
		s.reclaim()
		return nil
	}
	e := &entry{key: key, latestRev: prev, versions: s.storeVersions(key, versions)}
	s.insert(e)
	s.resize(e)

	s.reclaim()
	if prev > s.seq {
		s.seq = prev
	}
	return nil
}

func (s *Store) storeVersions(key string, versions []Version) []stored {
	out := make([]stored, len(versions))
	for i, v := range versions {
		out[i] = stored{Rev: v.Rev, ref: s.arena.add(key, v.Rev, v.Data, v.SourceVersion)}
	}
	return out
}

func (s *Store) evictTo(limit int64) {
	for s.used > limit {
		it, _ := s.order.Min()
		s.remove(s.entries[it.key])
	}
}
