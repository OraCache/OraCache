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
	for _, n := range []int{100, 150, 225, 330, 490, 700} {
		before := c.limit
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
	if n, _ := c.next(adaptiveSample(&c, 0, 0, 0)); n != 32 {
		t.Fatal("one no-progress sample should not reduce")
	}
	if n, r := c.next(adaptiveSample(&c, 0, 0, 0)); n != 16 || r != "backoff_no_progress" {
		t.Fatalf("stalled feedback %d %q", n, r)
	}
}

func TestPulseAdaptiveLatencyNeedsRepeatedPressure(t *testing.T) {
	c := pulseCapacityController{limit: 32, ceiling: 192, previousRPS: 200, previousLatency: 10, haveBaseline: true}
	if n, r := c.next(adaptiveSample(&c, 100, 0, 50)); n != 32 || r != "hold_latency_check" {
		t.Fatalf("reacted to single spike %d %q", n, r)
	}
	// Recovery should clear the pressure and permit throughput probing.
	if n, r := c.next(adaptiveSample(&c, 160, 0, 10)); n != 48 || r != "probe_up" {
		t.Fatalf("did not recover %d %q", n, r)
	}
	if n, _ := c.next(adaptiveSample(&c, 100, 0, 60)); n != 48 {
		t.Fatal("reduced after single spike")
	}
	if n, r := c.next(adaptiveSample(&c, 100, 0, 60)); n != 24 || r != "backoff_latency" {
		t.Fatalf("sustained spike not reduced %d %q", n, r)
	}
	for range 3 {
		if n, _ := c.next(adaptiveSample(&c, 130, 0, 10)); n != 24 {
			t.Fatal("oscillated immediately")
		}
	}
	if n, r := c.next(adaptiveSample(&c, 120, 0, 10)); n != 36 || r != "probe_up" {
		t.Fatalf("no re-probe following cooldown %d %q", n, r)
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
	if w.Success != 1 || w.Errors != 0 || w.PeakInFlight != 1 || w.InFlight != 0 || w.Limit != 1 || w.NextLimit != 2 || w.MeanLatencyMS != 10 {
		t.Fatalf("wrong observations %#v", w)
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
	w = l.finish(time.Second)
	if w.Success != 0 || w.Errors != 1 || w.InFlight != 0 || w.PeakInFlight != 2 || w.Limit != 2 || w.NextLimit != 2 || w.Reason != "drain" {
		t.Fatalf("wrong drain %#v", w)
	}
	if newPulseAdaptiveLane(0, 8).acquire(context.Background()) {
		t.Fatal("disabled lane admitted")
	}
}
