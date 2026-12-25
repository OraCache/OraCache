package store

import "bytes"

// Include the watermark and per-version metadata in the checkpoint budget.
const timestampBytes = 24

func versionSize(n int, ts *int64) int64 {
	size := int64(versionOverhead + n)
	if ts != nil {
		size += timestampBytes
	}
	return size
}

func (v stored) size() int64 { return versionSize(v.dataLen(), v.Timestamp) }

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

// A full removal leaves a bounded watermark with no CAS revision. Such keys
// participate in snapshots and transfers but never evict a live entry.
func (s *Store) remember(key string, ts *int64) {
	if ts == nil {
		return
	}
	e := &entry{key: key, maxVersion: ts}
	e.size = e.computeSize()
	s.insert(e)
}

func (s *Store) trimTombstones(save func(*entry)) {
	for s.tombstoneBytes > 0 && s.tombstoneBytes > s.cfg.MaxBytes-s.used {
		it, _ := s.tombstones.Min()
		e := s.entries[it.key]
		if save != nil {
			save(e)
		}
		s.remove(e)
	}
}

func (s *Store) checkVersion(e *entry, data []byte, timestamp int64) (PutResult, bool) {
	if e == nil || e.maxVersion == nil || timestamp > *e.maxVersion {
		return PutResult{}, false
	}
	conflict := PutResult{PutConflict, e.latestRev}
	for _, v := range e.versions {
		if v.Timestamp != nil && *v.Timestamp == timestamp {
			if bytes.Equal(v.ref.data(), data) {
				return PutResult{PutUnchanged, v.Rev}, true
			}
			return conflict, true
		}
	}
	if timestamp == *e.maxVersion || s.cfg.StaleVersionPolicy == RejectStale {
		return conflict, true
	}
	if len(e.versions) == 0 || e.versions[len(e.versions)-1].Timestamp == nil || *e.versions[len(e.versions)-1].Timestamp < timestamp {
		return PutResult{PutIgnored, e.latestRev}, true
	}
	return PutResult{}, false
}

func ordered(prev uint64, a *int64, rev uint64, b *int64) bool {
	if a != nil && b != nil {
		return *a < *b
	}
	return prev < rev
}

// Input is in revision order. A legacy write starts a new ordering interval.
func sortHistory(vs []stored) bool {
	for i, v := range vs {
		if v.Timestamp == nil {
			continue
		}
		j := i
		for j > 0 && vs[j-1].Timestamp != nil && *vs[j-1].Timestamp >= *v.Timestamp {
			if *vs[j-1].Timestamp == *v.Timestamp {
				return false
			}
			vs[j] = vs[j-1]
			j--
		}
		vs[j] = v
	}
	return true
}
