package loadbenchmark

import (
	"testing"
	"time"
)

func TestTimelineActualIntervalsAndMissingLatency(t *testing.T) {
	obs := []phaseObservation{
		{at: 100 * time.Millisecond, latency: time.Millisecond, valid: true, source: "hit"},
		{at: 700 * time.Millisecond, latency: 3 * time.Millisecond, valid: true, source: "miss", selects: 1},
		{at: 2250 * time.Millisecond, valid: false},
	}
	series := phaseSeries("warm", obs, 2500*time.Millisecond, false)
	if len(series.Windows) != 3 || series.Partial || series.IntervalMS != 1000 {
		t.Fatalf("unexpected series: %+v", series)
	}
	first, empty, last := series.Windows[0], series.Windows[1], series.Windows[2]
	if first.Completed != 2 || first.Success != 2 || first.RPS != 2 || first.P95MS == nil || *first.P95MS != 3 || first.ResponseSelects != 1 || first.Hits != 1 || first.Misses != 1 {
		t.Fatalf("window counts or latency: %+v", first)
	}
	if empty.Completed != 0 || empty.P95MS != nil || empty.RPS != 0 {
		t.Fatalf("empty window invented a latency: %+v", empty)
	}
	if last.StartMS != 2000 || last.EndMS != 2500 || last.Completed != 1 || last.Errors != 1 || last.RPS != 2 || last.P95MS != nil {
		t.Fatalf("final partial-duration window: %+v", last)
	}
}

func TestTimelineBounded(t *testing.T) {
	series := phaseSeries("direct", nil, 2*time.Hour, true)
	if len(series.Windows) > maxTimelineWindows || !series.Partial || series.Windows[len(series.Windows)-1].EndMS != milliseconds(2*time.Hour) {
		t.Fatalf("unbounded or incomplete timeline: windows=%d", len(series.Windows))
	}
}
