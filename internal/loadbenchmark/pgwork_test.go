package loadbenchmark

import (
	"math"
	"testing"
)

func pgWorkSample(exec float64, hits, reads, rows, tempRead, tempWrite int64, epoch string, dealloc int64) *pgWorkSnapshot {
	return &pgWorkSnapshot{ExecutionMS: &exec, SharedHits: &hits, SharedReads: &reads, Rows: &rows, TempReads: &tempRead, TempWrites: &tempWrite, StatsReset: epoch, Dealloc: &dealloc}
}

func TestPGWorkDelta(t *testing.T) {
	before := pgWorkSample(10, 100, 20, 50, 5, 2, "epoch", 0)
	after := pgWorkSample(15.25, 110, 24, 53, 6, 2, "epoch", 0)
	got, issue := pgWorkDelta(before, after, 3)
	want := PGWork{ExecutionMS: 5.25, SharedHits: 10, SharedReads: 4, Rows: 3, TempReads: 1}
	if got == nil || *got != want || issue != "" {
		t.Fatalf("invalid difference: %+v %q", got, issue)
	}
	zero, issue := pgWorkDelta(after, after, 0)
	if zero == nil || *zero != (PGWork{}) || issue != "" {
		t.Fatalf("measured zero lost: %+v %q", zero, issue)
	}
	if got, issue := pgWorkDelta(nil, nil, 5); got != nil || issue != "" {
		t.Fatalf("legacy missing counters became zero: %+v %q", got, issue)
	}
}

func TestPGWorkRejectsInconsistentSnapshots(t *testing.T) {
	before := pgWorkSample(10, 100, 20, 50, 5, 2, "epoch", 0)
	for _, tc := range []struct {
		name    string
		after   *pgWorkSnapshot
		selects int64
		issue   string
	}{
		{"missing fields", &pgWorkSnapshot{}, 3, "incomplete"},
		{"nonfinite time", pgWorkSample(math.Inf(1), 110, 24, 53, 6, 2, "epoch", 0), 3, "incomplete"},
		{"reset", pgWorkSample(1, 1, 1, 1, 0, 0, "new", 0), 3, "reset_or_eviction"},
		{"eviction", pgWorkSample(15, 110, 24, 53, 6, 2, "epoch", 1), 3, "reset_or_eviction"},
		{"decrease", pgWorkSample(9, 110, 24, 53, 6, 2, "epoch", 0), 3, "counter_decreased"},
		{"unmatched", pgWorkSample(15, 110, 24, 53, 6, 2, "epoch", 0), 0, "counter_inconsistent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, issue := pgWorkDelta(before, tc.after, tc.selects)
			if got != nil || issue != tc.issue {
				t.Fatalf("unsafe difference accepted: %+v %q", got, issue)
			}
		})
	}
}
