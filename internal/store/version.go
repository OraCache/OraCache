package store

import "bytes"

type tombstone struct {
	Key        string `json:"key"`
	MaxVersion int64  `json:"max_version"`
}

func (t tombstone) size() int64 { return int64(keyOverhead + len(t.Key)) }

func (v Version) size() int64 {
	size := int64(versionOverhead + len(v.Data))
	if v.Timestamp != nil {
		size += 16
	}
	return size
}

func entrySize(key string, v Version) int64 { return int64(keyOverhead+len(key)+8) + v.size() }

func copyTimestamp(timestamp *int64) *int64 {
	if timestamp == nil {
		return nil
	}
	value := *timestamp
	return &value
}

func maxTimestamp(current, candidate *int64) *int64 {
	if current == nil || (candidate != nil && *candidate > *current) {
		return candidate
	}
	return current
}

func copyVersion(v Version) Version {
	return Version{Rev: v.Rev, Data: clone(v.Data), Timestamp: copyTimestamp(v.Timestamp)}
}

func (s *Store) maxVersion(key string, e *entry) *int64 {
	if e != nil {
		return e.maxVersion
	}
	if el := s.tombstones[key]; el != nil {
		version := el.Value.(tombstone).MaxVersion
		return &version
	}
	return nil
}

func (s *Store) remember(key string, timestamp *int64) {
	if timestamp == nil {
		return
	}
	s.forget(key)
	record := tombstone{Key: key, MaxVersion: *timestamp}
	s.tombstones[key] = s.tombstoneOrder.PushBack(record)
	s.tombstoneBytes += record.size()
}

func (s *Store) forget(key string) {
	if el := s.tombstones[key]; el != nil {
		s.tombstoneBytes -= el.Value.(tombstone).size()
		s.tombstoneOrder.Remove(el)
		delete(s.tombstones, key)
	}
}

func (s *Store) trimTombstones() {
	for s.tombstoneBytes > 0 && s.used+s.tombstoneBytes > s.cfg.MaxBytes {
		s.forget(s.tombstoneOrder.Front().Value.(tombstone).Key)
	}
}

func (s *Store) checkVersion(key string, e *entry, data []byte, timestamp int64, maxVersion *int64, latest uint64) (PutResult, bool) {
	conflict := PutResult{Status: PutConflict, Rev: latest}
	ignored := PutResult{Status: PutIgnored, Rev: latest}
	if e != nil {
		for _, v := range e.versions {
			if v.Timestamp != nil && *v.Timestamp == timestamp {
				if bytes.Equal(v.Data, data) {
					return PutResult{Status: PutUnchanged, Rev: v.Rev}, true
				}
				return conflict, true
			}
		}
	}
	if maxVersion == nil || timestamp > *maxVersion {
		return PutResult{}, false
	}
	if timestamp == *maxVersion || s.cfg.StaleVersionPolicy == RejectStale {
		return conflict, true
	}
	if s.cfg.StaleVersionPolicy == IgnoreStale || e == nil {
		return ignored, true
	}
	candidate := Version{Data: data, Timestamp: &timestamp}
	higher := 0
	minBytes := entrySize(key, candidate)
	for _, v := range e.versions {
		if newer(v, candidate) {
			higher++
			minBytes += v.size()
		}
	}
	if higher == 0 || higher >= s.cfg.MaxVersions || minBytes > s.cfg.MaxBytes {
		return ignored, true
	}
	return PutResult{}, false
}
