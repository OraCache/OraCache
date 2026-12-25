package loadbenchmark

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

const (
	journalVersion  = 1
	maxJournalBytes = 32 << 20 // eight bounded run records, including full traces
)

type journalDocument struct {
	Version int   `json:"version"`
	Runs    []Run `json:"runs"` // oldest to newest; immutable terminal records
}

// JournalStatus reports local durability separately from measurement validity.
// A storage failure never changes the reported outcome of a completed benchmark.
type JournalStatus struct {
	Persistent bool   `json:"persistent"`
	SavedRuns  int    `json:"saved_runs"`
	Error      string `json:"error,omitempty"`
}

func terminalRun(run Run) bool {
	return run.State == "done" || run.State == "cancelled" || run.State == "error"
}

func validateJournal(doc journalDocument) error {
	if doc.Version != journalVersion {
		return fmt.Errorf("unsupported benchmark journal version %d", doc.Version)
	}
	if len(doc.Runs) > maxRunHistory {
		return errors.New("benchmark journal exceeds retained run limit")
	}
	ids := make(map[string]struct{}, len(doc.Runs))
	for _, run := range doc.Runs {
		if !terminalRun(run) || !validRunID(run.ID) {
			return errors.New("benchmark journal contains a nonterminal or invalid run")
		}
		if _, exists := ids[run.ID]; exists {
			return errors.New("benchmark journal contains duplicate run IDs")
		}
		ids[run.ID] = struct{}{}
		_, errStart := time.Parse(time.RFC3339Nano, run.StartedAt)
		_, errFinish := time.Parse(time.RFC3339Nano, run.FinishedAt)
		if errStart != nil || errFinish != nil {
			return errors.New("benchmark journal contains invalid run timestamps")
		}
		if run.Completed < 0 || run.Total < run.Completed || len(run.Results) > 3 || len(run.Series) > 3 || len(run.WriteObservations) > maxReplicationRequests || len(run.NetworkChecks) > 8 {
			return errors.New("benchmark journal contains out-of-bounds observations")
		}
		for _, series := range run.Series {
			if len(series.Windows) > maxTimelineWindows {
				return errors.New("benchmark journal contains too many timeline windows")
			}
		}
		if run.Settings.Scenario == "stress" {
			if err := validateStressRecord(run); err != nil {
				return err
			}
		} else if run.Settings.Scenario != "read" && run.Settings.Scenario != "replication" {
			return errors.New("benchmark journal contains an unknown experiment scenario")
		}
	}
	return nil
}

func readJournal(path string) (journalDocument, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return journalDocument{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxJournalBytes {
		return journalDocument{}, errors.New("benchmark journal must be a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return journalDocument{}, fmt.Errorf("open journal: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxJournalBytes+1))
	if err != nil || len(data) > maxJournalBytes {
		return journalDocument{}, errors.New("benchmark journal unreadable or larger than limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var doc journalDocument
	if err := decoder.Decode(&doc); err != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		return journalDocument{}, errors.New("benchmark journal JSON is malformed or incompatible")
	}
	if err := validateJournal(doc); err != nil {
		return journalDocument{}, err
	}
	return doc, nil
}

// writeJournal replaces the whole small bounded journal atomically. The old
// file remains intact on encoding/disk errors before rename. Sync the file and
// its containing directory so a completed local write survives restart.
func writeJournal(path string, runs []Run) error {
	doc := journalDocument{Version: journalVersion, Runs: runs}
	if err := validateJournal(doc); err != nil {
		return err
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("encode journal: %w", err)
	}
	if len(data) > maxJournalBytes {
		return errors.New("benchmark journal serialization exceeds limit")
	}
	directory := filepath.Dir(path)
	file, err := os.CreateTemp(directory, ".benchmark-journal-*")
	if err != nil {
		return fmt.Errorf("create journal temporary file: %w", err)
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return fmt.Errorf("write journal: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync journal: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close journal: %w", err)
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return fmt.Errorf("replace journal: %w", err)
	}
	dir, err := os.Open(directory)
	if err != nil {
		return fmt.Errorf("open journal directory: %w", err)
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync journal directory: %w", err)
	}
	return nil
}

// ConfigureJournal is called only at generator startup, before serving traffic.
// A blank path preserves the session-only behavior. An invalid existing journal
// is not overwritten; the operator can recover the file and start again.
func (s *Service) ConfigureJournal(path string) error {
	if path == "" {
		return nil
	}
	if !filepath.IsAbs(path) || filepath.Clean(path) == filepath.Dir(filepath.Clean(path)) {
		return errors.New("benchmark journal must be an absolute file path")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.run.State != "idle" || len(s.history) != 0 || s.journalPath != "" {
		return errors.New("benchmark journal is startup configuration only")
	}
	doc, err := readJournal(path)
	if errors.Is(err, os.ErrNotExist) {
		doc = journalDocument{Version: journalVersion, Runs: []Run{}}
		if err := writeJournal(path, doc.Runs); err != nil {
			return fmt.Errorf("initialize benchmark journal: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("read benchmark journal (kept unchanged): %w", err)
	}
	s.journalPath = path
	s.history = doc.Runs
	s.journalStatus = JournalStatus{Persistent: true, SavedRuns: len(doc.Runs)}
	return nil
}

func (s *Service) journalStorageStatus() JournalStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.journalStatus
}

// persistJournalLocked is outside all timed phases and runs after network
// cleanup. Preserve the in-memory snapshot even if a disk write fails.
func (s *Service) persistJournalLocked() {
	if s.journalPath == "" {
		return
	}
	if err := writeJournal(s.journalPath, s.history); err != nil {
		slog.Warn("save benchmark journal", "error", err)
		s.journalStatus.Error = "journal_write_failed"
		return
	}
	s.journalStatus = JournalStatus{Persistent: true, SavedRuns: len(s.history)}
}
