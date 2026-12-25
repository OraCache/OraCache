package store

import (
	"fmt"
	"slices"
)

type Write struct {
	Key         string
	Data        []byte
	ExpectedRev *uint64
	Timestamp   *int64
}

// PutBatchPlanned applies a protected batch in request order. The admission
// callback sees the complete outbox and the final LRU projection in one go.
// Until admission succeeds, retain only the entries replaced or evicted by
// this batch. Save only the first pre-batch state of each key.
func (s *Store) PutBatchPlanned(items []Write, deadline int64, admit func([]PutPlan, []string) error) ([]PutResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if deadline < 0 {
		return nil, fmt.Errorf("store: invalid expiration deadline")
	}
	start, clock := s.seq, s.clock
	undo := make(map[string]*entry)
	save := func(e *entry) {
		if _, seen := undo[e.key]; !seen {
			old := *e
			undo[e.key] = &old
		}
	}
	rollback := func() {
		for key, old := range undo {
			if e := s.entries[key]; e != nil {
				s.remove(e)
			}
			if old == nil {
				continue
			}
			// Dropped records remain readable, but their segments may have been reclaimed.
			old.versions = slices.Clone(old.versions)
			for i, v := range old.versions {
				old.versions[i].ref = s.arena.addRaw(v.ref.record())
			}
			s.entries[key] = old
			if old.latestRev != 0 {
				s.used += old.size
			}
			s.orderBytes += 4 + int64(len(key))
			s.indexOrder(old)
		}
		s.seq, s.clock = start, clock
		s.deadlines = nil
		s.order.Ascend(func(it recency) bool { s.indexDeadline(s.entries[it.key]); return true })
		s.reclaim()
	}
	plans := make([]PutPlan, len(items))
	results := make([]PutResult, len(items))
	for i, w := range items {
		result, err := s.putLocked(w.Key, w.Data, w.ExpectedRev, w.Timestamp, true, deadline, func(p PutPlan) error {
			plans[i] = p
			return nil
		}, save)
		if err != nil {
			rollback()
			return nil, err
		}
		if result.Status == PutOK {
			if _, seen := undo[w.Key]; !seen {
				undo[w.Key] = nil
			}
		}
		results[i] = result
	}
	if err := admit(plans, s.importVictims(s.used, recency{}, lruChange{})); err != nil {
		rollback()
		return nil, err
	}
	return results, nil
}
