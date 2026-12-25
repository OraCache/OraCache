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
	if c.ExpiresAt < 0 || v.Rev == 0 || int64(len(c.Key))+int64(len(v.Data))+recordHeader > maxRecord || len(v.Data) > cfg.MaxValueBytes || keep < 1 || keep > cfg.MaxVersions ||
		keep > len(versions)+1 {
		return nil, fmt.Errorf("store: invalid replica version")
	}
	pos := len(versions)
	if v.Timestamp != nil {
		for i, old := range versions {
			if old.Timestamp == nil {
				pos = len(versions)
				continue
			}
			if *old.Timestamp == *v.Timestamp {
				return nil, fmt.Errorf("store: duplicate replica timestamp")
			}
			if *old.Timestamp > *v.Timestamp && pos == len(versions) {
				pos = i
			}
		}
	}
	drop := len(versions) + 1 - keep
	if pos < drop {
		return nil, fmt.Errorf("store: replica discarded incoming version")
	}
	versions = slices.Delete(versions, 0, drop)
	return slices.Insert(versions, pos-drop, v), nil
}

// ApplyReplicaBatch stages only touched keys. A transient version can exceed
// the budget if another bucket has already used the space freed by a later
// eviction in this batch. Check the final footprint before publishing anything.
func (s *Store) ApplyReplicaBatch(changes []ReplicaChange) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.applyReplicaBatch(changes, true)
}

func (s *Store) applyReplicaBatch(changes []ReplicaChange, enforceBudget bool) error {
	type pending struct {
		maxVersion *int64
		versions   []Version
		latestRev  uint64
		removed    bool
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
					versions[i] = Version{Rev: v.Rev, Data: v.ref.data(), Timestamp: v.Timestamp}
				}
				p.latestRev = old.latestRev
				p.maxVersion = old.maxVersion
				if old.latestRev != 0 {
					used -= old.size
				} else {
					p.removed = true
				}
			}
		}
		if c.Delete && p.latestRev == 0 {
			return fmt.Errorf("store: missing replica key")
		}
		if !c.Delete {
			if c.Version.Rev <= p.latestRev {
				return fmt.Errorf("store: invalid replica version")
			}
			// A writer can forget its bounded tombstone before the replica.
			if p.latestRev == 0 {
				p.maxVersion = nil
			}
			p.latestRev = c.Version.Rev
			p.maxVersion = maxTimestamp(p.maxVersion, c.Version.Timestamp)
		} else if c.Version.Rev == 0 {
			p.latestRev = 0
			p.removed = true
		}
		versions, err := c.apply(versions, s.cfg)
		if err != nil {
			return err
		}
		seq = max(seq, c.Version.Rev)
		p.versions = versions
		next[c.Key] = p
	}
	for key, p := range next {
		versions := p.versions
		if p.latestRev != 0 {
			used += int64(keyOverhead + len(key))
			if p.maxVersion != nil {
				used += timestampBytes
			}
			for _, v := range versions {
				used += versionSize(len(v.Data), v.Timestamp)
			}
		}
	}
	if enforceBudget && used > s.cfg.MaxBytes {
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
				s.remember(c.Key, copyTimestamp(p.maxVersion))
				continue
			}
			if e == nil {
				e = &entry{key: c.Key, latestRev: p.latestRev}
				s.insert(e)
			} else {
				s.dropVersions(e.versions)
			}
			e.latestRev = p.latestRev
			e.maxVersion = copyTimestamp(p.maxVersion)
			e.versions = s.storeVersions(c.Key, versions)
			s.resize(e)
			if c.Delete && e.maxVersion != nil {
				s.indexOrder(e)
			}
		}
		if !c.Delete && e != nil && e.latestRev != 0 {
			s.unlink(e)
			e.expiresAt = c.ExpiresAt
			s.linkNewest(e)
		}
	}
	s.seq = seq
	s.trimTombstones(nil)
	s.reclaim()
	return nil
}

// PutReplicated applies a source-assigned version. The source sends evictions
// separately, because its LRU also accounts for reads.
func (s *Store) PutReplicated(key string, version Version) error {
	if key == "" || int64(len(key))+int64(len(version.Data))+recordHeader > maxRecord || len(version.Data) > s.cfg.MaxValueBytes {
		return fmt.Errorf("store: invalid replicated key or value size")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if version.Rev <= s.seq {
		return fmt.Errorf("store: replicated revision %d must follow %d", version.Rev, s.seq)
	}
	var deadline int64
	keep := 1
	if e := s.entries[key]; e != nil {
		deadline = e.expiresAt
		keep = min(s.cfg.MaxVersions, len(e.versions)+1)
	}
	return s.applyReplicaBatch([]ReplicaChange{{Key: key, Version: version, ExpiresAt: deadline, Retained: uint32(keep)}}, false)
}

func (s *Store) Versions(key string) []Version {
	versions, _ := s.VersionState(key)
	return versions
}

func (s *Store) VersionState(key string) ([]Version, *int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[key]
	if e == nil {
		return nil, nil
	}
	var out []Version
	for _, v := range e.versions {
		out = append(out, Version{Rev: v.Rev, Data: clone(v.ref.data()), Timestamp: copyTimestamp(v.Timestamp)})
	}
	return out, copyTimestamp(e.maxVersion)
}

func (s *Store) ReplaceVersions(key string, versions []Version) error {
	return s.ReplaceVersionState(key, versions, nil)
}

func (s *Store) ReplaceVersionState(key string, versions []Version, maxVersion *int64) error {
	if key == "" || len(versions) > s.cfg.MaxVersions {
		return fmt.Errorf("store: invalid replacement key or version count")
	}
	var latest uint64
	watermark := maxVersion
	seenRev := make(map[uint64]bool, len(versions))
	seenTime := make(map[int64]bool, len(versions))
	byRevision, byVersion := true, true
	for i, v := range versions {
		if v.Rev == 0 || seenRev[v.Rev] || len(v.Data) > s.cfg.MaxValueBytes || int64(len(key))+int64(len(v.Data))+recordHeader > maxRecord {
			return fmt.Errorf("store: invalid replacement version")
		}
		seenRev[v.Rev] = true
		if v.Timestamp != nil {
			if seenTime[*v.Timestamp] || maxVersion != nil && *v.Timestamp > *maxVersion {
				return fmt.Errorf("store: invalid replacement timestamp")
			}
			seenTime[*v.Timestamp] = true
		}
		if i > 0 {
			prev := versions[i-1]
			byRevision = byRevision && prev.Rev < v.Rev
			byVersion = byVersion && ordered(prev.Rev, prev.Timestamp, v.Rev, v.Timestamp)
		}
		latest = max(latest, v.Rev)
		watermark = maxTimestamp(watermark, v.Timestamp)
	}
	if !byRevision && !byVersion {
		return fmt.Errorf("store: unordered replacement versions")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.entries[key]; old != nil {
		if latest == 0 {
			watermark = maxTimestamp(watermark, old.maxVersion)
		}
		s.remove(old)
	}
	if latest == 0 {
		s.remember(key, copyTimestamp(watermark))
	} else {
		history := s.storeVersions(key, versions)
		if !byVersion {
			sortHistory(history)
		}
		e := &entry{key: key, latestRev: latest, maxVersion: copyTimestamp(watermark), versions: history}
		s.insert(e)
		s.resize(e)
	}
	s.trimTombstones(nil)
	s.reclaim()
	s.seq = max(s.seq, latest)
	return nil
}

func (s *Store) storeVersions(key string, versions []Version) []stored {
	out := make([]stored, len(versions))
	for i, v := range versions {
		out[i] = stored{Rev: v.Rev, Timestamp: copyTimestamp(v.Timestamp), ref: s.arena.add(key, v.Rev, v.Data)}
	}
	return out
}

func (s *Store) evictTo(limit int64) {
	var start recency
	for s.used > limit {
		var victim recency
		s.order.AscendGreaterOrEqual(start, func(it recency) bool {
			if it.latestRev == 0 {
				return true
			}
			victim = it
			return false
		})
		start.rec = victim.rec + 1
		s.evict(s.entries[victim.key])
	}
}
