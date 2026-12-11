package store

import "fmt"

func (s *Store) Versions(key string) []Version {
	versions, _ := s.VersionState(key)
	return versions
}

func (s *Store) VersionState(key string) ([]Version, *int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Version
	e := s.entries[key]
	if e != nil {
		for _, v := range e.versions {
			out = append(out, copyVersion(v))
		}
	}
	return out, copyTimestamp(s.maxVersion(key, e))
}

func (s *Store) ReplaceVersions(key string, versions []Version) error {
	return s.ReplaceVersionState(key, versions, nil)
}

func (s *Store) ReplaceVersionState(key string, versions []Version, maxVersion *int64) error {
	if key == "" || len(versions) > s.cfg.MaxVersions {
		return fmt.Errorf("store: invalid replacement key or version count")
	}
	var prev uint64
	e := &entry{key: key}
	timestamps := make(map[int64]bool, len(versions))
	for _, v := range versions {
		if v.Rev <= prev || len(v.Data) > s.cfg.MaxValueBytes {
			return fmt.Errorf("store: invalid replacement version")
		}
		prev = v.Rev
		if v.Timestamp != nil {
			if (maxVersion != nil && *v.Timestamp > *maxVersion) || timestamps[*v.Timestamp] {
				return fmt.Errorf("store: invalid replacement timestamp")
			}
			timestamps[*v.Timestamp] = true
			e.maxVersion = maxTimestamp(e.maxVersion, v.Timestamp)
		}
		e.insert(copyVersion(v))
	}
	e.maxVersion = copyTimestamp(maxTimestamp(e.maxVersion, maxVersion))
	if (len(versions) > 1 || (len(versions) == 1 && e.maxVersion != nil)) && e.computeSize() > s.cfg.MaxBytes {
		return fmt.Errorf("store: replacement exceeds memory budget")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.trimTombstones()
	if old := s.entries[key]; old != nil {
		s.remove(old)
	}
	if len(versions) == 0 {
		s.remember(key, maxTimestamp(s.maxVersion(key, nil), e.maxVersion))
		return nil
	}
	s.forget(key)
	e.elem = s.lru.PushFront(e)
	s.entries[key] = e
	s.resize(e)
	s.evict(e)
	if prev > s.seq {
		s.seq = prev
	}
	return nil
}
