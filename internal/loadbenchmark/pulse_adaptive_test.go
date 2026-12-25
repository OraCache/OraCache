package loadbenchmark

import (
	"context"
	"testing"
	"time"
)

func adaptiveSample(c *pulseCapacityController, successes, errors int, latency float64) PulseAdaptiveWindow {
	return PulseAdaptiveWindow{EndMS: 500, Limit: c.limit, PeakInFlight: c.limit, MeanInFlight: float64(c.limit), Success: successes, Errors: errors, MeanLatencyMS: latency}
}

func TestPulseAdaptiveRampsAndRespectsCeiling(t *testing.T) {
	c := pulseCapacityController{limit: 8, ceiling: 64}
	for _, n := range []int{100, 150, 225, 330, 490, 700, 1000} {
		before := c.limit
		if limit, _ := c.next(adaptiveSample(&c, n, 0, 10)); limit != before {
			t.Fatalf("probe changed cap before two windows: %d → %d", before, limit)
		}
		limit, _ := c.next(adaptiveSample(&c, n, 0, 10))
		if limit < before || limit > 64 {
			t.Fatalf("invalid ramp %d → %d", before, limit)
		}
	}
	if c.limit != 64 {
		t.Fatalf("did not find available capacity: %d", c.limit)
	}
}

func TestPulseAdaptiveFailureAndNoProgress(t *testing.T) {
	c := pulseCapacityController{limit: 64, ceiling: 128}
	if n, r := c.next(adaptiveSample(&c, 50, 5, 90)); n != 32 || r != "backoff_errors" {
		t.Fatalf("failure feedback %d %q", n, r)
	}
	if n, _ := c.next(adaptiveSample(&c, 100, 0, 50)); n != 32 {
		t.Fatal("immediate rebound")
	}
	c = pulseCapacityController{limit: 32, ceiling: 128}
	for range 3 {
		if n, _ := c.next(adaptiveSample(&c, 0, 0, 0)); n != 32 {
			t.Fatal("brief no-progress sample should not reduce")
		}
	}
	if n, r := c.next(adaptiveSample(&c, 0, 0, 0)); n != 16 || r != "backoff_no_progress" {
		t.Fatalf("stalled feedback %d %q", n, r)
	}
}

func TestPulseAdaptiveProbeRollbackDoesNotCascadeOnGlobalSpike(t *testing.T) {
	// Stable 8 slots: 200 successes/s. Probe 12 slots: sustained lower
	// goodput and much higher latency. Restore exactly 8, not 6 or 1.
	c := pulseCapacityController{limit: 8, ceiling: 192}
	c.next(adaptiveSample(&c, 100, 0, 10))
	if n, r := c.next(adaptiveSample(&c, 100, 0, 10)); n != 12 || r != "probe_up" {
		t.Fatalf("missing probe %d %q", n, r)
	}
	if n, r := c.next(adaptiveSample(&c, 50, 0, 60)); n != 12 || r != "hold_sampling" {
		t.Fatalf("reacted to one window %d %q", n, r)
	}
	if n, r := c.next(adaptiveSample(&c, 50, 0, 60)); n != 8 || r != "rollback_probe" {
		t.Fatalf("did not rollback to prior stable cap %d %q", n, r)
	}
	// Shared infrastructure continues to slow down at the same cap. This
	// cannot establish a capacity regression, even with very high latency.
	for i := range 10 {
		n, r := c.next(adaptiveSample(&c, max(1, 50-i*5), 0, float64(100+i*100)))
		if n < 8 {
			t.Fatalf("global spike throttled below starting floor %d %q", n, r)
		}
	}
}

func TestPulseAdaptiveProbeKeepsThroughputGainAndReprobesPlateau(t *testing.T) {
	c := pulseCapacityController{limit: 8, ceiling: 32}
	c.next(adaptiveSample(&c, 100, 0, 10))
	c.next(adaptiveSample(&c, 100, 0, 10))
	// Latency rose greatly, but throughput also gained: no rollback.
	c.next(adaptiveSample(&c, 150, 0, 90))
	if n, r := c.next(adaptiveSample(&c, 150, 0, 90)); n != 18 || r != "probe_up" {
		t.Fatalf("throttled productive capacity %d %q", n, r)
	}
	c.next(adaptiveSample(&c, 150, 0, 100))
	if n, r := c.next(adaptiveSample(&c, 150, 0, 100)); n != 18 || r != "hold_plateau" {
		t.Fatalf("plateau handling %d %q", n, r)
	}
	for range 2 {
		if n, _ := c.next(adaptiveSample(&c, 150, 0, 100)); n != 18 {
			t.Fatal("no plateau hold")
		}
	}
	c.next(adaptiveSample(&c, 150, 0, 100))
	if n, r := c.next(adaptiveSample(&c, 150, 0, 100)); n != 27 || r != "probe_up" {
		t.Fatalf("permanent plateau cap %d %q", n, r)
	}
}

func TestPulseAdaptiveLaneBoundedCancellationAndMeasuredCounts(t *testing.T) {
	l := newPulseAdaptiveLane(4, 1)
	if !l.acquire(context.Background()) {
		t.Fatal("first slot not admitted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if l.acquire(ctx) {
		t.Fatal("admitted canceled work")
	}
	l.release(10*time.Millisecond, false)
	w := l.tick(500 * time.Millisecond)
	if w.Success != 1 || w.Errors != 0 || w.PeakInFlight != 1 || w.InFlight != 0 || w.Limit != 1 || w.NextLimit != 1 || w.MeanLatencyMS != 10 {
		t.Fatalf("wrong observations %#v", w)
	}
	// A second independent sample is required before increasing admission.
	if !l.acquire(context.Background()) {
		t.Fatal("first slot unavailable")
	}
	l.release(10*time.Millisecond, false)
	w = l.tick(time.Second)
	if w.NextLimit != 2 {
		t.Fatalf("raised limit not observed %#v", w)
	}
	if !l.acquire(context.Background()) || !l.acquire(context.Background()) {
		t.Fatal("raised capacity not usable")
	}
	waiting, cancelWaiting := context.WithCancel(context.Background())
	defer cancelWaiting()
	result := make(chan bool, 1)
	go func() { result <- l.acquire(waiting) }()
	cancelWaiting()
	select {
	case admitted := <-result:
		if admitted {
			t.Fatal("admitted past limit")
		}
	case <-time.After(time.Second):
		t.Fatal("waiting worker failed to cancel")
	}
	l.abandon()
	l.release(30*time.Millisecond, true)
	w = l.finish(1500 * time.Millisecond)
	if w.Success != 0 || w.Errors != 1 || w.InFlight != 0 || w.PeakInFlight != 2 || w.Limit != 2 || w.NextLimit != 2 || w.Reason != "drain" {
		t.Fatalf("wrong drain %#v", w)
	}
	if newPulseAdaptiveLane(0, 8).acquire(context.Background()) {
		t.Fatal("disabled lane admitted")
	}
}
