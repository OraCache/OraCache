package loadbenchmark

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Pulse selects the comparative open-loop HTTP protocol. Old clients and
// journals without this field retain their original semantics.
const pulseMax = 256

type PulseSettings struct {
	WriteRPS      int  `json:"write_rps"`
	Auto          bool `json:"auto_concurrency"`
	DurationSec   int  `json:"duration_sec,omitempty"`
	SaturateRead  bool `json:"saturate_read,omitempty"`
	SaturateWrite bool `json:"saturate_write,omitempty"`
}

func (p *PulseSettings) saturated() bool { return p.SaturateRead || p.SaturateWrite }

type pulseContext struct{}

func statsSuffix(ctx context.Context) string {
	if ctx.Value(pulseContext{}) != nil {
		return "?pulse=1"
	}
	return ""
}

type PulseCounts struct {
	Select     int `json:"select"`
	Update     int `json:"update"`
	Get        int `json:"get"`
	Fill       int `json:"fill"`
	Invalidate int `json:"invalidate"`
}

func (m *PulseCounts) add(o PulseCounts) {
	m.Select += o.Select
	m.Update += o.Update
	m.Get += o.Get
	m.Fill += o.Fill
	m.Invalidate += o.Invalidate
}

type PulseOp struct {
	// Optional pointers preserve the distinction between absent legacy
	// observations and a measured zero in new runs.
	Planned   *int     `json:"planned,omitempty"`
	Scheduled *int     `json:"scheduled,omitempty"`
	Completed *int     `json:"completed,omitempty"`
	Sent      int      `json:"sent"`
	Success   int      `json:"success"`
	Errors    int      `json:"errors"`
	Late      int      `json:"late"`
	Capacity  int      `json:"capacity"`
	P50       *float64 `json:"p50_ms,omitempty"`
	P95       *float64 `json:"p95_ms,omitempty"`
	P99       *float64 `json:"p99_ms,omitempty"`
}
type PulseWindow struct {
	Read    PulseOp     `json:"read"`
	Write   PulseOp     `json:"write"`
	Ops     PulseCounts `json:"ops"`
	Missing int         `json:"missing"`
}
type PulseResult struct {
	PulseWindow
	Peak          int      `json:"peak_in_flight"`
	Limit         int      `json:"limit"`
	Verified      int      `json:"verified_writes"`
	PGUpdates     *int64   `json:"pg_updates,omitempty"`
	OfferedMS     *float64 `json:"offered_ms,omitempty"`
	LatencyMethod string   `json:"latency_method,omitempty"`
}
type pulseOffer struct {
	id    int
	write bool
	due   time.Duration
}

// pulseCursor merges two independent monotonic schedules without staging a
// full offer record per request. Ties deliberately retain the historical GET-first order.
type pulseCursor struct {
	cfg                Settings
	ids                []int
	index, read, write int
}

func newPulseCursor(cfg Settings, ids []int) *pulseCursor {
	return &pulseCursor{cfg: cfg, ids: ids}
}

func (c *pulseCursor) next() (pulseOffer, bool) {
	if c.index == len(c.ids) {
		return pulseOffer{}, false
	}
	id := c.ids[c.index]
	c.index++
	if c.cfg.RateMode == rateUnlimited {
		c.read++
		return pulseOffer{id: id}, true
	}
	rr, wr := c.cfg.RPS, c.cfg.Pulse.WriteRPS
	isWrite := wr > 0 && (rr == 0 || int64(c.write)*int64(rr) < int64(c.read)*int64(wr))
	seq, rate := c.read, rr
	if isWrite {
		seq, rate = c.write, wr
		c.write++
	} else {
		c.read++
	}
	return pulseOffer{id: id, write: isWrite, due: time.Duration(int64(seq) * int64(time.Second) / int64(rate))}, true
}

func pulsePlan(cfg Settings, ids []int) []pulseOffer {
	c := newPulseCursor(cfg, ids)
	out := make([]pulseOffer, 0, len(ids))
	for o, ok := c.next(); ok; o, ok = c.next() {
		out = append(out, o)
	}
	return out
}

func pulseSaturationSlots(p *PulseSettings, limit int) (read, write int) {
	if p.SaturateRead && p.SaturateWrite {
		write = max(1, limit/4)
		read = limit - write
	} else if p.SaturateRead {
		read = limit
	} else if p.SaturateWrite {
		write = limit
	}
	return read, write
}

type pulseResponse struct {
	data      []byte
	source    string
	ops       PulseCounts
	observed  bool
	integrity bool
	elapsed   time.Duration
	err       error
}

func (s *Service) pulseRequest(ctx context.Context, base, ns, mode, view string, o pulseOffer) pulseResponse {
	method := "GET"
	if o.write {
		method = "PUT"
	}
	req, e := http.NewRequestWithContext(ctx, method, fmt.Sprintf("%s/pulse/profiles/%d?namespace=%s&view=%s&mode=%s", base, o.id, ns, view, mode), nil)
	if e != nil {
		return pulseResponse{err: e}
	}
	t := time.Now()
	res, e := s.client.Do(req)
	if e != nil {
		return pulseResponse{err: e}
	}
	defer res.Body.Close()
	data, e := io.ReadAll(io.LimitReader(res.Body, 65537))
	out := pulseResponse{data: data, source: res.Header.Get("X-Profile-Source"), elapsed: time.Since(t), err: e, observed: true}
	for k, ptr := range map[string]*int{"Select": &out.ops.Select, "Update": &out.ops.Update, "Get": &out.ops.Get, "Fill": &out.ops.Fill, "Invalidate": &out.ops.Invalidate} {
		n, e := strconv.Atoi(res.Header.Get("X-Pulse-" + k))
		if e != nil || n < 0 || n > 4 {
			out.observed = false
		} else {
			*ptr = n
		}
	}
	if len(data) > 65536 {
		out.integrity = true
	}
	if !out.observed || len(data) > 65536 || res.StatusCode != 200 {
		out.err = fmt.Errorf("profile %s returned HTTP %d or missing counters", method, res.StatusCode)
	}
	return out
}

type pulseReference struct{ baseline, updated [32]byte }

var cityToken = regexp.MustCompile(`("city"\s*:\s*)"[^"\\]*"`)

func referenceFor(data []byte, id int) (pulseReference, error) {
	var p struct {
		ID   int    `json:"id"`
		City string `json:"city"`
	}
	if json.Unmarshal(data, &p) != nil || p.ID != id || p.City == "" || !cityToken.Match(data) {
		return pulseReference{}, errors.New("invalid seeded profile")
	}
	alt := cityToken.ReplaceAll(data, []byte(`${1}"Pulse `+strconv.Itoa(id)+`"`))
	return pulseReference{sha256.Sum256(data), sha256.Sum256(alt)}, nil
}

// prepare/verification requests use the internal control URL, outside the
// measured interval. They do not occupy offer slots or increment run progress.
func (s *Service) preparePulse(ctx context.Context, ns, view string) error {
	req, e := http.NewRequestWithContext(ctx, "POST", s.control+"/pulse/prepare?namespace="+ns+"&view="+view, nil)
	if e != nil {
		return e
	}
	r, e := s.client.Do(req)
	if e != nil {
		return e
	}
	defer r.Body.Close()
	io.Copy(io.Discard, r.Body)
	if r.StatusCode != 200 {
		return fmt.Errorf("prepare HTTP %d", r.StatusCode)
	}
	return nil
}
func pulseParallel(ctx context.Context, ids []int, f func(int) error) error {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	sem := make(chan struct{}, 16)
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			if e := f(id); e != nil {
				mu.Lock()
				if first == nil {
					first = e
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return first
}
func (s *Service) executePulse(ctx context.Context, cfg Settings, ids, uids []int, ns string) error {
	ctx = context.WithValue(ctx, pulseContext{}, true)
	saturated := cfg.Pulse.saturated()
	planned := newPulseCursor(cfg, ids)
	if !saturated {
		for _, ok := planned.next(); ok; _, ok = planned.next() {
		}
	}
	duration := time.Duration(cfg.Pulse.DurationSec) * time.Second
	refs := map[int]pulseReference{}
	var rm sync.Mutex
	for _, phase := range []string{"direct", "cold", "warm"} {
		s.phase("warming_db")
		phaseNS := ns + "-" + phase
		if e := s.preparePulse(ctx, phaseNS, cfg.View); e != nil {
			return e
		}
		if phase != "cold" {
			e := pulseParallel(ctx, uids, func(id int) error {
				mode := "direct"
				if phase == "warm" {
					mode = "cache"
				}
				r := s.pulseRequest(ctx, s.control, phaseNS, mode, cfg.View, pulseOffer{id: id})
				if r.err != nil {
					return r.err
				}
				if phase == "direct" {
					ref, e := referenceFor(r.data, id)
					if e != nil {
						return e
					}
					rm.Lock()
					refs[id] = ref
					rm.Unlock()
				} else if sha256.Sum256(r.data) != refs[id].baseline {
					return errors.New("warm seed differs from direct baseline")
				}
				return nil
			})
			if e != nil {
				return e
			}
		}
		if phase == "direct" {
			if e := s.verifyMeasuredNetwork(ctx, "prepared", cfg.Network); e != nil {
				return e
			}
		}
		before, e := s.stats(ctx)
		if e != nil || before.PGUpdates == nil {
			return errors.New("PostgreSQL baseline counters unavailable")
		}
		limit := cfg.Concurrency
		if cfg.Pulse.Auto {
			limit = pulseMax
		}
		rec := &pulseRecorder{mode: phase, limit: limit, plannedRead: planned.read, plannedWrite: planned.write, duration: duration, readRPS: cfg.RPS, writeRPS: cfg.Pulse.WriteRPS, approximate: saturated}
		mode := "cache"
		if phase == "direct" {
			mode = "direct"
		}
		written := map[int]bool{}
		firstErr, firstIntegrity := "", ""
		sem := make(chan struct{}, limit)
		var wg sync.WaitGroup
		s.mu.Lock()
		s.run.Phase = phase
		rec.start = time.Now()
		s.pulse = rec
		s.mu.Unlock()
		add := func(offer pulseOffer, kind byte) {
			s.mu.Lock()
			rec.record(pulseEvent{when: time.Since(rec.start), kind: kind, write: offer.write})
			if kind != 's' && !saturated {
				s.run.Completed++
			}
			s.mu.Unlock()
		}
		inFlight := 0
		perform := func(o pulseOffer) bool {
			s.mu.Lock()
			now := time.Since(rec.start)
			if ctx.Err() != nil || duration > 0 && now >= duration {
				if !saturated {
					rec.record(pulseEvent{when: now, kind: 'l', write: o.write})
					s.run.Completed++
				}
				s.mu.Unlock()
				return false
			}
			rec.record(pulseEvent{when: now, kind: 's', write: o.write})
			inFlight++
			rec.peak = max(rec.peak, inFlight)
			s.mu.Unlock()
			r := s.pulseRequest(ctx, s.base, phaseNS, mode, cfg.View, o)
			if r.err == nil {
				if o.write {
					var ack struct {
						ID   int    `json:"id"`
						City string `json:"city"`
					}
					if json.Unmarshal(r.data, &ack) != nil || ack.ID != o.id || ack.City != "Pulse "+strconv.Itoa(o.id) || r.ops.Update != 1 || r.source != "write" {
						r.err = errors.New("write acknowledgment mismatch")
						r.integrity = true
					}
				} else {
					h := sha256.Sum256(r.data)
					ref := refs[o.id]
					if h != ref.baseline && (cfg.Pulse.WriteRPS == 0 && !cfg.Pulse.SaturateWrite || h != ref.updated) {
						r.err = errors.New("profile contents differ from seeded or written value")
						r.integrity = true
					}
				}
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			inFlight--
			k := byte('c')
			if r.err != nil {
				k = 'e'
				if firstErr == "" {
					firstErr = r.err.Error()
				}
				// A failed PUT reporting an UPDATE may have committed without
				// a verified acknowledgement; never continue on that evidence.
				if firstIntegrity == "" && (r.integrity || o.write && r.ops.Update > 0) {
					firstIntegrity = r.err.Error()
				}
			} else if o.write {
				written[o.id] = true
			}
			// Timestamp under the same lock as record(): completed buckets
			// become immutable and reusable by concurrent status snapshots.
			rec.record(pulseEvent{when: time.Since(rec.start), kind: k, write: o.write, latency: milliseconds(r.elapsed), source: r.source, ops: r.ops, observed: r.observed})
			if !saturated {
				s.run.Completed++
			}
			return true
		}
		timer := time.NewTimer(time.Hour)
		timer.Stop()
		if saturated {
			// Two independent closed-loop rings. No scheduled target or drop
			// count is invented: each worker starts another HTTP operation only
			// after its actual preceding response, until the offer deadline.
			var readIndex, writeIndex atomic.Uint64
			readSlots, writeSlots := pulseSaturationSlots(cfg.Pulse, limit)
			for _, lane := range []struct {
				write bool
				slots int
				index *atomic.Uint64
			}{{false, readSlots, &readIndex}, {true, writeSlots, &writeIndex}} {
				for range lane.slots {
					wg.Go(func() {
						for ctx.Err() == nil && time.Since(rec.start) < duration {
							i := lane.index.Add(1) - 1
							if !perform(pulseOffer{id: ids[i%uint64(len(ids))], write: lane.write}) {
								return
							}
						}
					})
				}
			}
		} else {
			cursor := newPulseCursor(cfg, ids)
			for o, ok := cursor.next(); ok && ctx.Err() == nil; o, ok = cursor.next() {
				if d := o.due - time.Since(rec.start); d > 0 {
					timer.Reset(d)
					select {
					case <-timer.C:
					case <-ctx.Done():
					}
				}
				if ctx.Err() != nil {
					break
				}
				now := time.Since(rec.start)
				grace := max(time.Millisecond, min(5*time.Millisecond, time.Second/time.Duration(max(1, cfg.RPS+cfg.Pulse.WriteRPS))))
				if cfg.RateMode != rateUnlimited && (now-o.due > grace || duration > 0 && now >= duration) {
					add(o, 'l')
					continue
				}
				if cfg.RateMode == rateUnlimited {
					select {
					case sem <- struct{}{}:
					case <-ctx.Done():
						continue
					}
				} else {
					select {
					case sem <- struct{}{}:
					default:
						add(o, 'b')
						continue
					}
				}
				wg.Go(func() {
					defer func() { <-sem }()
					perform(o)
				})
			}
		}
		// The requested duration is the full offered interval, even at 1 RPS
		// (last due is at t=0). Workers have an existing 5s HTTP timeout;
		// cancellation interrupts both the timer and the remaining RPCs.
		if left := duration - time.Since(rec.start); duration > 0 && left > 0 && ctx.Err() == nil {
			timer.Reset(left)
			select {
			case <-timer.C:
			case <-ctx.Done():
			}
		}
		timer.Stop()
		wg.Wait()
		s.mu.Lock()
		rec.end = time.Now()
		capture := rec.capture()
		s.mu.Unlock()
		l, series, pr, latency := capture.snapshot(true)
		series.Partial = ctx.Err() != nil
		if ctx.Err() != nil {
			s.mu.Lock()
			s.run.Series = append(s.run.Series, series)
			if saturated && pr.OfferedMS != nil {
				s.run.Completed = min(s.run.Total, s.run.Completed+int(*pr.OfferedMS))
			}
			s.pulse = nil
			s.mu.Unlock()
			return ctx.Err()
		}
		after, e := s.stats(ctx)
		if e != nil || after.PGUpdates == nil {
			return errors.New("PostgreSQL end counters unavailable")
		}
		pgWrites := *after.PGUpdates - *before.PGUpdates
		pr.PGUpdates = &pgWrites
		result := Result{Mode: phase, Requests: pr.Read.Sent + pr.Write.Sent, Success: l.Success, Errors: l.Errors, DurationMS: l.ElapsedMS, RPS: l.RPS, P50MS: latency.p50, P95MS: l.P95MS, P99MS: latency.p99, Hits: l.Hits, Misses: l.Misses, DBSelects: *after.AppSelects - *before.AppSelects, PGSelects: *after.PGSelects - *before.PGSelects, LatencyDistribution: latency.distribution, Pulse: &pr}
		result.PGWork, result.PGWorkIssue = pgWorkDelta(before.PGWork, after.PGWork, result.PGSelects)
		if l.Hits+l.Misses > 0 {
			result.HitRate = float64(l.Hits) / float64(l.Hits+l.Misses)
		}
		if result.DBSelects != int64(pr.Ops.Select) || result.PGSelects != int64(pr.Ops.Select) || pgWrites != int64(pr.Ops.Update) || pr.Missing > 0 || result.PGWorkIssue == "reset_or_eviction" || result.PGWorkIssue == "counter_decreased" || result.PGWorkIssue == "counter_inconsistent" {
			e = errors.New("phase operation counters disagree or are incomplete")
		} else if firstIntegrity != "" {
			e = errors.New(firstIntegrity)
		} else if firstErr != "" && !saturated {
			e = errors.New(firstErr)
		}
		// In saturation, explicit server rejections with complete operation
		// counters and no integrity failure are genuine throughput/error
		// observations. Finish all stages; unknown attribution or an
		// unverified write above still terminates the experiment.
		// Independently verify the committed value from both paths AFTER timing.
		if e == nil {
			keys := make([]int, 0, len(written))
			for id := range written {
				keys = append(keys, id)
			}
			e = pulseParallel(ctx, keys, func(id int) error {
				d := s.pulseRequest(ctx, s.control, phaseNS, "direct", cfg.View, pulseOffer{id: id})
				if d.err != nil {
					return d.err
				}
				if sha256.Sum256(d.data) != refs[id].updated {
					return errors.New("committed city not visible in PostgreSQL")
				}
				if phase != "direct" {
					c := s.pulseRequest(ctx, s.control, phaseNS, "cache", cfg.View, pulseOffer{id: id})
					if c.err != nil {
						return c.err
					}
					if !bytes.Equal(c.data, d.data) {
						return errors.New("stale profile after write")
					}
				}
				return nil
			})
			if e == nil {
				pr.Verified = len(keys)
			}
		}
		s.mu.Lock()
		s.run.Results = append(s.run.Results, result)
		s.run.Series = append(s.run.Series, series)
		if saturated && pr.OfferedMS != nil {
			s.run.Completed = min(s.run.Total, s.run.Completed+int(*pr.OfferedMS))
		}
		s.pulse = nil
		s.mu.Unlock()
		if e != nil {
			return fmt.Errorf("%s: %w", phase, e)
		}
		if phase != "warm" {
			if e = s.verifyMeasuredNetwork(ctx, "after_"+phase, cfg.Network); e != nil {
				return e
			}
		}
	}
	return nil
}
