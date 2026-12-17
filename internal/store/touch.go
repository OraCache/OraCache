package store

import "fmt"

// Touch updates LRU without changing expiration deadlines.
// Replicated state machines must call it only during committed apply.
func (s *Store) Touch(key string, observedRev uint64) bool {
	return s.touch(key, observedRev, 0)
}

// TouchWithExpiration promotes the key and extends its shared expiration
// deadline if the observed revision is still retained.
// expiresAt is an absolute deadline in Unix milliseconds.
func (s *Store) TouchWithExpiration(key string, observedRev uint64, expiresAt int64) (bool, error) {
	if expiresAt <= 0 {
		return false, fmt.Errorf("store: expiration deadline must be positive")
	}
	return s.touch(key, observedRev, expiresAt), nil
}

func (s *Store) touch(key string, observedRev uint64, expiresAt int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if observedRev == 0 {
		return false
	}

	e := s.entries[key]
	if e == nil {
		return false
	}

	found := false
	for _, v := range e.versions {
		if v.Rev == observedRev {
			found = true
			break
		}
	}
	if !found {
		return false
	}

	if expiresAt > e.expiresAt {
		e.expiresAt = expiresAt
	}

	s.lru.MoveToFront(e.elem)
	return true
}
