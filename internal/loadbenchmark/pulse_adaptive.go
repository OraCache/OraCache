package loadbenchmark

import (
	"context"
	"sync"
	"time"
)

const pulseAdaptivePolicy = "adaptive-capacity-v2"

// PulseAdaptiveWindow records a measured controller interval, including ramping
// and the next admission limit. No offered RPS or omitted requests are inferred.
type PulseAdaptiveWindow struct {
	StartMS       float64 `json:"start_ms"`
	EndMS         float64 `json:"end_ms"`
	Limit         int     `json:"limit"`
	NextLimit     int     `json:"next_limit"`
	InFlight      int     `json:"in_flight"`
	PeakInFlight  int     `json:"peak_in_flight"`
	MeanInFlight  float64 `json:"mean_in_flight"`
	Success       int     `json:"success"`
	Errors        int     `json:"errors"`
	MeanLatencyMS float64 `json:"mean_latency_ms"`
	Reason        string  `json:"reason"`
}

// pulseCapacityController is deliberately independent of the worker pool and
// clock. It probes for sustainable goodput (successful completions per second),
// not a nominal RPS target. Latency and no-progress observations guard against
// queue inflation. A reduction never cancels admitted work.
type pulseCapacityController struct {
	limit, ceiling                            int
	probeBase                                 int
	baseRPS, baseLatency                      float64
	cooldown                                  int
	idleSeconds                               float64
	sampleWindows, sampleSuccess              int
	sampleSeconds, busySeconds, sampleLatency float64
}

func (c *pulseCapacityController) resetSample() {
	c.sampleWindows, c.sampleSuccess = 0, 0
	c.sampleSeconds, c.busySeconds, c.sampleLatency = 0, 0, 0
}

func (c *pulseCapacityController) backoff(reason string) (int, string) {
	// Only explicit error pressure or sustained absence of completion can
	// reduce below the known preceding probe cap. No request is canceled.
	c.limit = max(1, c.limit/2)
	c.probeBase, c.cooldown, c.idleSeconds = 0, 3, 0
	c.resetSample()
	return c.limit, reason
}

func (c *pulseCapacityController) next(w PulseAdaptiveWindow) (int, string) {
	if c.ceiling == 0 {
		return 0, "disabled"
	}
	seconds := (w.EndMS - w.StartMS) / 1000
	if seconds <= 0 {
		return c.limit, "hold"
	}
	completed := w.Success + w.Errors
	busy := w.MeanInFlight >= 0.65*float64(c.limit) || w.PeakInFlight >= c.limit
	if completed == 0 && busy {
		c.idleSeconds += seconds
	} else {
		c.idleSeconds = 0
	}
	if w.Errors > 0 && (float64(w.Errors)/float64(completed) >= 0.1 || w.Errors >= 2 && float64(w.Errors)/float64(completed) >= 0.01) {
		return c.backoff("backoff_errors")
	}
	if c.idleSeconds >= 2 {
		return c.backoff("backoff_no_progress")
	}
	if c.cooldown > 0 {
		c.cooldown--
		return c.limit, "hold_after_backoff"
	}

	// Compare at least two measured windows at one admission cap. A global
	// latency change while the cap is unchanged is not evidence that reducing
	// concurrency will help. Only a deliberate capacity probe can roll back.
	c.sampleWindows++
	c.sampleSeconds += seconds
	c.sampleSuccess += w.Success
	c.sampleLatency += float64(w.Success) * w.MeanLatencyMS
	if busy {
		c.busySeconds += seconds
	}
	if c.sampleWindows < 2 {
		return c.limit, "hold_sampling"
	}
	if c.sampleSuccess == 0 || c.busySeconds < 0.5*c.sampleSeconds {
		c.resetSample()
		return c.limit, "hold_observing"
	}
	rps := float64(c.sampleSuccess) / c.sampleSeconds
	latency := c.sampleLatency / float64(c.sampleSuccess)
	c.resetSample()
	if c.probeBase > 0 {
		// An actual increase must substantially reduce successful goodput and
		// inflate latency before it is rejected. Return to the preceding cap,
		// never blindly halve from the current cap. Unrelated later jitter at
		// that unchanged cap cannot trigger a second rollback.
		if rps < c.baseRPS*0.85 && latency > c.baseLatency*1.6+10 {
			c.limit = c.probeBase
			c.probeBase = 0
			c.cooldown = 2
			return c.limit, "rollback_probe"
		}
		plateau := rps < c.baseRPS*1.05
		c.probeBase = 0
		if plateau && c.limit < c.ceiling {
			c.cooldown = 2
			return c.limit, "hold_plateau"
		}
	}
	if c.limit == c.ceiling {
		return c.limit, "at_ceiling"
	}
	c.probeBase, c.baseRPS, c.baseLatency = c.limit, rps, latency
	c.limit = min(c.ceiling, c.limit+max(1, c.limit/2))
	return c.limit, "probe_up"
}

// pulseAdaptiveLane owns admission for one operation type. Worker count stays
// at the configured ceiling; waiters sleep on a bounded notification channel.
// A single wake is cascaded only while there is available capacity, avoiding
// waking every worker on each successful HTTP response.
type pulseAdaptiveLane struct {
	mu                              sync.Mutex
	changed                         chan struct{}
	controller                      pulseCapacityController
	last, windowStart               time.Time
	startMS                         float64
	active, peak, success, failures int
	occupancySeconds, latencyMS     float64
}

func newPulseAdaptiveLane(maxSlots, initialSlots int) *pulseAdaptiveLane {
	now := time.Now()
	maxSlots = max(0, maxSlots)
	initialSlots = min(maxSlots, max(1, initialSlots))
	return &pulseAdaptiveLane{changed: make(chan struct{}, 1), controller: pulseCapacityController{limit: initialSlots, ceiling: maxSlots}, last: now, windowStart: now}
}

func (l *pulseAdaptiveLane) account(now time.Time) {
	l.occupancySeconds += now.Sub(l.last).Seconds() * float64(l.active)
	l.last = now
}

func (l *pulseAdaptiveLane) wake() {
	if l.active < l.controller.limit {
		select {
		case l.changed <- struct{}{}:
		default:
		}
	}
}

func (l *pulseAdaptiveLane) acquire(ctx context.Context) bool {
	for {
		l.mu.Lock()
		if ctx.Err() != nil || l.controller.ceiling == 0 {
			l.mu.Unlock()
			return false
		}
		if l.active < l.controller.limit {
			l.account(time.Now())
			l.active++
			l.peak = max(l.peak, l.active)
			l.wake()
			l.mu.Unlock()
			return true
		}
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-l.changed:
		}
	}
}

func (l *pulseAdaptiveLane) abandon() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.account(time.Now())
	l.active--
	l.wake()
}

func (l *pulseAdaptiveLane) release(elapsed time.Duration, failed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.account(time.Now())
	l.active--
	if failed {
		l.failures++
	} else {
		l.success++
		l.latencyMS += float64(elapsed) / float64(time.Millisecond)
	}
	l.wake()
}

func (l *pulseAdaptiveLane) measure(elapsed time.Duration, adapt bool) PulseAdaptiveWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.account(now)
	w := PulseAdaptiveWindow{StartMS: l.startMS, EndMS: float64(elapsed) / float64(time.Millisecond), Limit: l.controller.limit, NextLimit: l.controller.limit, InFlight: l.active, PeakInFlight: l.peak, Success: l.success, Errors: l.failures, Reason: "drain"}
	if seconds := now.Sub(l.windowStart).Seconds(); seconds > 0 {
		w.MeanInFlight = l.occupancySeconds / seconds
	}
	if l.success > 0 {
		w.MeanLatencyMS = l.latencyMS / float64(l.success)
	}
	if adapt {
		w.NextLimit, w.Reason = l.controller.next(w)
	}
	l.startMS = w.EndMS
	l.windowStart = now
	l.occupancySeconds = 0
	l.latencyMS = 0
	l.success = 0
	l.failures = 0
	l.peak = l.active
	l.wake()
	return w
}

func (l *pulseAdaptiveLane) tick(elapsed time.Duration) PulseAdaptiveWindow {
	return l.measure(elapsed, true)
}
func (l *pulseAdaptiveLane) finish(elapsed time.Duration) PulseAdaptiveWindow {
	return l.measure(elapsed, false)
}
