package store

type Write struct {
	Key         string
	Data        []byte
	ExpectedRev *uint64
}

// PutBatchPlanned applies a protected batch in request order. The admission
// callback sees the complete outbox and the final LRU projection in one go.
// Until admission succeeds, retain only the entries replaced or evicted by
// this batch. Reversing the changes also handles repeated keys and CAS.
func (s *Store) PutBatchPlanned(items []Write, deadline int64, admit func([]PutPlan, []string) error) ([]PutResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	type change struct {
		key           string // set for insertions
		old, previous *entry
	}
	var undo []change
	save := func(e *entry) {
		c := change{old: e}
		if prev := e.elem.Prev(); prev != nil {
			c.previous = prev.Value.(*entry)
		}
		undo = append(undo, c)
	}
	start := s.seq
	rollback := func() {
		for i := len(undo) - 1; i >= 0; i-- {
			c := undo[i]
			if c.old == nil {
				s.remove(s.entries[c.key])
				continue
			}
			e := c.old
			if c.previous == nil {
				e.elem = s.lru.PushFront(e)
			} else {
				e.elem = s.lru.InsertAfter(e, c.previous.elem)
			}
			s.entries[e.key] = e
			s.used += e.size
		}
		s.seq = start
	}
	plans := make([]PutPlan, len(items))
	results := make([]PutResult, len(items))
	for i, w := range items {
		result, err := s.putLocked(w.Key, w.Data, w.ExpectedRev, deadline, func(p PutPlan) error {
			plans[i] = p
			return nil
		}, save)
		if err != nil {
			rollback()
			return nil, err
		}
		if result.Status == PutOK {
			undo = append(undo, change{key: w.Key})
		}
		results[i] = result
	}
	if err := admit(plans, s.importVictims(s.used, s.lru.Back(), lruChange{})); err != nil {
		rollback()
		return nil, err
	}
	return results, nil
}
