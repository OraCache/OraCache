package loadbenchmark

import (
	"context"
	"sync"
	"time"
)

const pulseAdaptivePolicy = "adaptive-capacity-v1"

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
	limit, ceiling                         int
	previousRPS, previousLatency           float64
	cooldown, idleWindows, pressureWindows int
	haveBaseline                           bool
}

func (c *pulseCapacityController) next(w PulseAdaptiveWindow) (int, string) {
	if c.ceiling == 0 {
		return 0, "disabled"
	}
	seconds := (w.EndMS - w.StartMS) / 1000
	if seconds <= 0 {
		return c.limit, "hold"
	}
	rps := float64(w.Success) / seconds
	completed := w.Success + w.Errors
	busy := w.MeanInFlight >= 0.65*float64(c.limit) || w.PeakInFlight >= c.limit
	if completed == 0 && busy {
		c.idleWindows++
	} else {
		c.idleWindows = 0
	}
	priorRPS, priorLatency, baseline := c.previousRPS, c.previousLatency, c.haveBaseline
	// Back off on actual failures, sustained lack of completions, or latency
	// inflation without corresponding goodput. The absolute allowance avoids
	// reacting to microsecond-scale jitter on local services.
	failure := w.Errors > 0 && (float64(w.Errors)/float64(completed) >= 0.1 || w.Errors >= 2 && float64(w.Errors)/float64(completed) >= 0.01)
	stalled := c.idleWindows >= 2
	inflated := baseline && busy && w.Success > 0 && w.MeanLatencyMS > priorLatency*1.6+10 && rps < priorRPS*1.15
	plateauPressure := baseline && busy && w.Success > 0 && rps < priorRPS*1.05 && w.MeanLatencyMS > priorLatency*1.15+3
	if inflated || plateauPressure {
		c.pressureWindows++
	} else {
		c.pressureWindows = 0
		if w.Success > 0 {
			c.previousRPS, c.previousLatency, c.haveBaseline = rps, w.MeanLatencyMS, true
		}
	}
	if failure || stalled || inflated && c.pressureWindows >= 2 {
		c.limit = max(1, c.limit/2)
		c.cooldown = 3
		c.idleWindows = 0
		c.pressureWindows = 0
		c.haveBaseline = false
		switch {
		case failure:
			return c.limit, "backoff_errors"
		case stalled:
			return c.limit, "backoff_no_progress"
		default:
			return c.limit, "backoff_latency"
		}
	}
	if (inflated || plateauPressure) && c.pressureWindows == 1 {
		return c.limit, "hold_latency_check"
	}
	if c.cooldown > 0 {
		c.cooldown--
		if c.cooldown == 0 {
			c.haveBaseline = false
		}
		return c.limit, "hold_after_backoff"
	}
	if w.Success == 0 || !busy {
		return c.limit, "hold_observing"
	}
	// A flat/declining goodput interval at busy slots suggests a throughput
	// knee. Reduce moderately if latency rose; otherwise hold, then re-probe.
	if baseline && rps < priorRPS*1.05 {
		if plateauPressure && c.pressureWindows >= 2 {
			c.limit = max(1, c.limit-max(1, c.limit/5))
			c.cooldown = 3
			c.pressureWindows = 0
			c.haveBaseline = false
			return c.limit, "backoff_plateau"
		}
		if c.limit == c.ceiling {
			return c.limit, "at_ceiling"
		}
		// A finite hold is preferable to treating one flat sample as a permanent
		// capacity limit. The next interval has no baseline and re-probes.
		c.cooldown = 2
		c.haveBaseline = false
		return c.limit, "hold_plateau"
	}
	if c.limit == c.ceiling {
		return c.limit, "at_ceiling"
	}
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
