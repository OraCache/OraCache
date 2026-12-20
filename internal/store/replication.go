package store

import "fmt"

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
	e.latestRev = version.Rev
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
	e.latestRev = prev
	e.elem = s.lru.PushFront(e)
	s.entries[key] = e
	s.resize(e)
	if prev > s.seq {
		s.seq = prev
	}
	return nil
}
