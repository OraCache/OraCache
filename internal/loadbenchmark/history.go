package loadbenchmark

import (
	"encoding/hex"
	"slices"
)

const maxRunHistory = 8

func validRunID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// cancelRun scopes a stop to one specific current experiment. The state stays
// running until all in-flight workers exit and network cleanup succeeds.
func (s *Service) cancelRun(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == "" || s.run.State != "running" || s.run.ID != id || s.cancel == nil {
		return false
	}
	s.run.CancelRequested = true
	s.cancel()
	return true
}

// rememberRunLocked retains immutable terminal snapshots only. Drop the
// oldest one explicitly so its measurement buffers can be reclaimed.
func (s *Service) rememberRunLocked() {
	if !validRunID(s.run.ID) || s.run.State == "running" || s.run.State == "idle" {
		return
	}
	if len(s.history) == maxRunHistory {
		s.history = slices.Delete(s.history, 0, 1)
	}
	s.history = append(s.history, s.run)
}

// runHistory returns recent metadata and phase summaries, newest first.
// Full interval and write traces are loaded individually by ID.
func (s *Service) runHistory() []Run {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Run, 0, len(s.history))
	for i := len(s.history) - 1; i >= 0; i-- {
		run := s.history[i]
		run.Series = nil
		run.WriteObservations = nil
		run.Live = nil
		out = append(out, run)
	}
	return out
}

func (s *Service) archivedRun(id string) (Run, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, run := range s.history {
		if run.ID == id {
			return run, true
		}
	}
	return Run{}, false
}
