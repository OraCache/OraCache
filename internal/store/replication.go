package store

import "fmt"

func (s *Store) Versions(key string) []Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Version
	if e := s.entries[key]; e != nil {
		for _, v := range e.versions {
			out = append(out, Version{Rev: v.Rev, Data: clone(v.ref.data())})
		}
	}
	return out
}

func (s *Store) ReplaceVersions(key string, versions []Version) error {
	if key == "" || len(versions) > s.cfg.MaxVersions {
		return fmt.Errorf("store: invalid replacement key or version count")
	}
	var prev uint64
	size := int64(keyOverhead + len(key))
	for _, v := range versions {
		if v.Rev <= prev || len(v.Data) > s.cfg.MaxValueBytes || int64(len(key))+int64(len(v.Data))+recordHeader > maxRecord {
			return fmt.Errorf("store: invalid replacement version")
		}
		prev = v.Rev
		size += int64(versionOverhead + len(v.Data))
	}
	if len(versions) > 1 && size > s.cfg.MaxBytes {
		return fmt.Errorf("store: replacement exceeds memory budget")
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
	e := &entry{key: key}
	for _, v := range versions {
		e.versions = append(e.versions, stored{Rev: v.Rev, ref: s.arena.add(key, v.Rev, v.Data)})
	}
	e.elem = s.lru.PushFront(e)
	s.entries[key] = e
	s.resize(e)
	s.evict(e)
	s.reclaim()
	if prev > s.seq {
		s.seq = prev
	}
	return nil
}
