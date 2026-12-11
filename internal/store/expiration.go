package store

import "fmt"

// Expire removes at most limit keys whose shared deadlines are <= cutoff.
// Removing a key removes all its versions.
func (s *Store) Expire(cutoff int64, limit int) ([]string, error) {
	if cutoff <= 0 {
		return nil, fmt.Errorf("store: expiration cutoff must be positive")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("store: expiration limit must be positive")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var expired []string
	for el := s.lru.Back(); el != nil && len(expired) < limit; {
		prev := el.Prev()
		e := el.Value.(*entry)

		if e.expiresAt > 0 && e.expiresAt <= cutoff {
			expired = append(expired, e.key)
			s.remove(e)
		}

		el = prev
	}
	return expired, nil
}
