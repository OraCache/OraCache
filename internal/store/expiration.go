package store

import "fmt"

// Expire removes at most limit keys whose shared deadlines are <= cutoff.
// Removing a key removes all its versions.
func (s *Store) Expire(cutoff int64, limit int) ([]string, error) {
	return s.ExpireWithAdmission(cutoff, limit, nil)
}

// ExpireWithAdmission selects expired keys before changing the store.
// If admit fails, the store remains unchanged.
// The callback runs under the store lock and must not call Store methods
// or modify the supplied key slice.
func (s *Store) ExpireWithAdmission(cutoff int64, limit int, admit func([]string) error) ([]string, error) {
	return s.expire(cutoff, limit, nil, admit)
}

// ExpireIf counts only accepted keys toward the limit. The predicate runs
// in LRU order under the store lock and must not call Store methods.
func (s *Store) ExpireIf(cutoff int64, limit int, accept func(string) bool) ([]string, error) {
	return s.expire(cutoff, limit, accept, nil)
}

func (s *Store) expire(cutoff int64, limit int, accept func(string) bool, admit func([]string) error) ([]string, error) {
	if cutoff <= 0 {
		return nil, fmt.Errorf("store: expiration cutoff must be positive")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("store: expiration limit must be positive")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var expired []string
	for el := s.lru.Back(); el != nil && len(expired) < limit; el = el.Prev() {
		e := el.Value.(*entry)
		if e.expiresAt > 0 && e.expiresAt <= cutoff && (accept == nil || accept(e.key)) {
			expired = append(expired, e.key)
		}
	}

	if len(expired) == 0 {
		return nil, nil
	}

	if admit != nil {
		if err := admit(expired); err != nil {
			return nil, err
		}
	}

	for _, key := range expired {
		s.remove(s.entries[key])
	}
	return expired, nil
}
