package loadbenchmark

import "math"

// PGWork is the observed difference of cumulative PostgreSQL statement
// counters during one completed phase. ExecutionMS sums SQL execution time;
// it is neither CPU time nor HTTP latency. Buffers count accesses, not unique
// pages or physical disk reads.
type PGWork struct {
	ExecutionMS float64 `json:"execution_ms"`
	SharedHits  int64   `json:"shared_blks_hit"`
	SharedReads int64   `json:"shared_blks_read"`
	Rows        int64   `json:"rows"`
	TempReads   int64   `json:"temp_blks_read"`
	TempWrites  int64   `json:"temp_blks_written"`
}

// Missing fields remain distinguishable from measured zero, including older
// profile services that expose only app_selects/pg_selects.
type pgWorkSnapshot struct {
	ExecutionMS *float64 `json:"execution_ms"`
	SharedHits  *int64   `json:"shared_blks_hit"`
	SharedReads *int64   `json:"shared_blks_read"`
	Rows        *int64   `json:"rows"`
	TempReads   *int64   `json:"temp_blks_read"`
	TempWrites  *int64   `json:"temp_blks_written"`
	StatsReset  string   `json:"stats_reset"`
	Dealloc     *int64   `json:"dealloc"`
}

func (s *pgWorkSnapshot) complete() bool {
	if s == nil || s.ExecutionMS == nil || s.StatsReset == "" || s.Dealloc == nil || *s.Dealloc < 0 ||
		math.IsNaN(*s.ExecutionMS) || math.IsInf(*s.ExecutionMS, 0) || *s.ExecutionMS < 0 {
		return false
	}
	for _, counter := range []*int64{s.SharedHits, s.SharedReads, s.Rows, s.TempReads, s.TempWrites} {
		if counter == nil || *counter < 0 {
			return false
		}
	}
	return true
}

// pgWorkDelta conservatively rejects a reset/entry eviction or a decreasing
// counter rather than fabricating a reduction. The legacy SQL count check
// remains independent. Known resets, eviction and inconsistent counters also
// invalidate the comparison; missing optional work counters stay unavailable.
func pgWorkDelta(before, after *pgWorkSnapshot, selects int64) (*PGWork, string) {
	if before == nil && after == nil {
		return nil, ""
	}
	if !before.complete() || !after.complete() {
		return nil, "incomplete"
	}
	if before.StatsReset != after.StatsReset || *before.Dealloc != *after.Dealloc {
		return nil, "reset_or_eviction"
	}
	delta := PGWork{
		ExecutionMS: *after.ExecutionMS - *before.ExecutionMS,
		SharedHits:  *after.SharedHits - *before.SharedHits,
		SharedReads: *after.SharedReads - *before.SharedReads,
		Rows:        *after.Rows - *before.Rows,
		TempReads:   *after.TempReads - *before.TempReads,
		TempWrites:  *after.TempWrites - *before.TempWrites,
	}
	if selects < 0 || delta.ExecutionMS < 0 || math.IsNaN(delta.ExecutionMS) || math.IsInf(delta.ExecutionMS, 0) ||
		delta.SharedHits < 0 || delta.SharedReads < 0 || delta.Rows < 0 || delta.TempReads < 0 || delta.TempWrites < 0 {
		return nil, "counter_decreased"
	}
	if selects == 0 && (delta.ExecutionMS > 0 || delta.SharedHits != 0 || delta.SharedReads != 0 || delta.Rows != 0 || delta.TempReads != 0 || delta.TempWrites != 0) {
		return nil, "counter_inconsistent"
	}
	return &delta, ""
}
