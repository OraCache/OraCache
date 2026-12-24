package loadbenchmark

import (
	"sort"
	"time"
)

const timelineInterval = time.Second
const maxTimelineWindows = 1080 // bounds the response even if a run times out

// PhaseWindow records completed HTTP requests in a real, non-overlapping
// interval relative to the measured phase start. Latency is absent without
// a successful response; a completed interval may legitimately contain 0 RPS.
type PhaseWindow struct {
	Pulse     *PulseWindow `json:"pulse,omitempty"`
	StartMS   float64      `json:"start_ms"`
	EndMS     float64      `json:"end_ms"`
	Completed int          `json:"completed"`
	Success   int          `json:"success"`
	Errors    int          `json:"errors"`
	RPS       float64      `json:"rps"`
	P50MS     *float64     `json:"p50_ms,omitempty"`
	P95MS     *float64     `json:"p95_ms,omitempty"`
	P99MS     *float64     `json:"p99_ms,omitempty"`
	Hits      int          `json:"hits"`
	Misses    int          `json:"misses"`
	// SELECT counts come from successful response headers, not a live PostgreSQL query.
	ResponseSelects int64 `json:"response_selects"`
}

// PhaseSeries contains actual interval aggregates, not resampled phase means.
// Partial is true while measuring or if the phase was interrupted before the
// final correctness/counter checks completed.
type PhaseSeries struct {
	Mode       string        `json:"mode"`
	IntervalMS float64       `json:"interval_ms"`
	Partial    bool          `json:"partial"`
	Windows    []PhaseWindow `json:"windows"`
}

type phaseObservation struct {
	at      time.Duration
	latency time.Duration
	valid   bool
	source  string
	selects int64
}

func observe(item sample, valid bool) phaseObservation {
	return phaseObservation{
		at: item.completedAt, latency: item.elapsed,
		valid: valid && item.err == nil, source: item.source, selects: item.selects,
	}
}

func milliseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func phaseSeries(mode string, observations []phaseObservation, elapsed time.Duration, partial bool) PhaseSeries {
	result := PhaseSeries{Mode: mode, IntervalMS: milliseconds(timelineInterval), Partial: partial, Windows: []PhaseWindow{}}
	if elapsed <= 0 {
		return result
	}
	// Divide a pathological duration into wider whole-second windows rather
	// than allocating an unbounded array. Normal runs use 1 s windows.
	interval := timelineInterval
	num := int((elapsed-1)/interval) + 1
	if num > maxTimelineWindows {
		interval *= time.Duration((num-1)/maxTimelineWindows + 1)
		num = int((elapsed-1)/interval) + 1
	}
	result.IntervalMS = milliseconds(interval)
	result.Windows = make([]PhaseWindow, num)
	latencies := make([][]float64, num)
	for i := range result.Windows {
		start := time.Duration(i) * interval
		end := min(elapsed, start+interval)
		result.Windows[i].StartMS = milliseconds(start)
		result.Windows[i].EndMS = milliseconds(end)
	}
	for _, obs := range observations {
		// Completion exactly at the final interval boundary belongs to its
		// last represented window. All real completions occur before end.
		index := min(num-1, max(0, int(obs.at/interval)))
		w := &result.Windows[index]
		w.Completed++
		if !obs.valid {
			w.Errors++
			continue
		}
		w.Success++
		w.ResponseSelects += obs.selects
		switch obs.source {
		case "hit":
			w.Hits++
		case "miss":
			w.Misses++
		}
		latencies[index] = append(latencies[index], milliseconds(obs.latency))
	}
	for i := range result.Windows {
		w := &result.Windows[i]
		w.RPS = 1000 * float64(w.Completed) / (w.EndMS - w.StartMS)
		if vals := latencies[i]; len(vals) > 0 {
			sort.Float64s(vals)
			p50, p95, p99 := percentile(vals, 50), percentile(vals, 95), percentile(vals, 99)
			w.P50MS, w.P95MS, w.P99MS = &p50, &p95, &p99
		}
	}
	return result
}
