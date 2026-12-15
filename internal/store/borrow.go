package store

// PeekBorrowed is Peek without the payload copy. On a hit, Version.Data aliases
// the immutable arena record: the caller MUST NOT modify it. The capacity is
// clipped, so append reallocates instead of touching neighbouring records.
//
// Arena records never change after they are written and are never recycled:
// segments are plain Go slices kept alive by the garbage collector, so the
// bytes stay valid and unchanged across later Puts, updates, eviction,
// compaction (which copies live records into a new segment) and Restore. They
// are retained only as long as the caller holds them.
//
// Public Get and Peek still return owned copies.
func (s *Store) PeekBorrowed(key string, rev uint64) GetResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookup(key, rev, false, true)
}
