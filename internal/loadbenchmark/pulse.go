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
	"sort"
	"strconv"
	"sync"
	"time"
)

// Pulse selects the comparative open-loop HTTP protocol. Old clients and
// journals without this field retain their original semantics.
const pulseMax = 256

type PulseSettings struct {
	WriteRPS int  `json:"write_rps"`
	Auto     bool `json:"auto_concurrency"`
}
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
	Sent     int      `json:"sent"`
	Success  int      `json:"success"`
	Errors   int      `json:"errors"`
	Late     int      `json:"late"`
	Capacity int      `json:"capacity"`
	P50      *float64 `json:"p50_ms,omitempty"`
	P95      *float64 `json:"p95_ms,omitempty"`
	P99      *float64 `json:"p99_ms,omitempty"`
}
type PulseWindow struct {
	Read    PulseOp     `json:"read"`
	Write   PulseOp     `json:"write"`
	Ops     PulseCounts `json:"ops"`
	Missing int         `json:"missing"`
}
type PulseResult struct {
	PulseWindow
	Peak      int    `json:"peak_in_flight"`
	Limit     int    `json:"limit"`
	Verified  int    `json:"verified_writes"`
	PGUpdates *int64 `json:"pg_updates,omitempty"`
}
type pulseOffer struct {
	id    int
	write bool
	due   time.Duration
}

func pulsePlan(cfg Settings, ids []int) []pulseOffer {
	rr, wr := cfg.RPS, cfg.Pulse.WriteRPS
	out := make([]pulseOffer, 0, len(ids))
	if cfg.RateMode == rateUnlimited {
		for _, id := range ids {
			out = append(out, pulseOffer{id: id})
		}
		return out
	}
	var r, w int
	for i := range ids {
		isWrite := wr > 0 && (rr == 0 || int64(w)*int64(rr) < int64(r)*int64(wr))
		seq, rate := r, rr
		if isWrite {
			seq, rate = w, wr
			w++
		} else {
			r++
		}
		out = append(out, pulseOffer{ids[i], isWrite, time.Duration(int64(seq) * int64(time.Second) / int64(rate))})
	}
	return out
}

type pulseResponse struct {
	data     []byte
	source   string
	ops      PulseCounts
	observed bool
	elapsed  time.Duration
	err      error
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

type pulseEvent struct {
	when     time.Duration
	kind     byte
	write    bool
	latency  float64
	source   string
	ops      PulseCounts
	observed bool
}

// kind s=start, c=success, e=error, l=late, b=capacity.
type pulseRecorder struct {
	mode        string
	start       time.Time
	end         time.Time
	events      []pulseEvent
	peak, limit int
}

func accumulate(w *PulseWindow, e pulseEvent, rv, wv *[]float64) {
	a := &w.Read
	v := rv
	if e.write {
		a = &w.Write
		v = wv
	}
	switch e.kind {
	case 's':
		a.Sent++
	case 'b':
		a.Capacity++
	case 'l':
		a.Late++
	case 'c', 'e':
		if e.kind == 'c' {
			a.Success++
			*v = append(*v, e.latency)
		} else {
			a.Errors++
		}
		if e.observed {
			w.Ops.add(e.ops)
		} else {
			w.Missing++
		}
	}
}
func quant(a *PulseOp, values []float64) {
	if len(values) > 0 {
		p50, p95, p99 := percentiles(values)
		a.P50 = &p50
		a.P95 = &p95
		a.P99 = &p99
	}
}
func (p *pulseRecorder) snapshot() (Live, PhaseSeries, PulseResult, []float64) {
	end := p.end
	if end.IsZero() {
		end = time.Now()
	}
	elapsed := end.Sub(p.start)
	ms := milliseconds(elapsed)
	n := max(1, min(maxTimelineWindows, int((elapsed-1)/time.Second)+1))
	ser := PhaseSeries{Mode: p.mode, IntervalMS: 1000, Partial: p.end.IsZero(), Windows: make([]PhaseWindow, n)}
	for i := range ser.Windows {
		w := &ser.Windows[i]
		w.StartMS = float64(i) * 1000
		w.EndMS = min(ms, w.StartMS+1000)
		w.Pulse = &PulseWindow{}
	}
	reads, writes := make([][]float64, n), make([][]float64, n)
	var allR, allW []float64
	res := PulseResult{Peak: p.peak, Limit: p.limit}
	l := Live{Mode: p.mode, ElapsedMS: ms}
	for _, e := range p.events {
		idx := min(n-1, max(0, int(e.when/time.Second)))
		w := &ser.Windows[idx]
		accumulate(w.Pulse, e, &reads[idx], &writes[idx])
		accumulate(&res.PulseWindow, e, &allR, &allW)
		if e.kind == 'c' {
			if e.source == "hit" {
				w.Hits++
				l.Hits++
			}
			if e.source == "miss" {
				w.Misses++
				l.Misses++
			}
		}
	}
	quant(&res.Read, allR)
	quant(&res.Write, allW)
	for i := range ser.Windows {
		w := &ser.Windows[i]
		r := &w.Pulse.Read
		v := &w.Pulse.Write
		quant(r, reads[i])
		quant(v, writes[i])
		w.Success = r.Success + v.Success
		w.Errors = r.Errors + v.Errors
		w.Completed = w.Success + w.Errors
		w.ResponseSelects = int64(w.Pulse.Ops.Select)
		both := append(reads[i], writes[i]...)
		if len(both) > 0 {
			x, y, z := percentiles(both)
			w.P50MS = &x
			w.P95MS = &y
			w.P99MS = &z
		}
		if w.EndMS > w.StartMS {
			w.RPS = float64(w.Completed) * 1000 / (w.EndMS - w.StartMS)
		}
	}
	l.Success = res.Read.Success + res.Write.Success
	l.Errors = res.Read.Errors + res.Write.Errors
	l.Completed = l.Success + l.Errors
	l.DBSelects = int64(res.Ops.Select)
	if ms > 0 {
		l.RPS = 1000 * float64(l.Completed) / ms
	}
	both := append(allR, allW...)
	sort.Float64s(both)
	l.P95MS = percentile(both, 95)
	l.Pulse = &res
	return l, ser, res, both
}
func (p *pulseRecorder) live(previous []PhaseSeries) (*Live, []PhaseSeries) {
	l, series, _, _ := p.snapshot()
	series.Partial = true
	return &l, append(previous, series)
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
func (s *Service) executePulse(ctx context.Context, cfg Settings, ids []int, ns string) error {
	ctx = context.WithValue(ctx, pulseContext{}, true)
	plan := pulsePlan(cfg, ids)
	uids := unique(ids)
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
		rec := &pulseRecorder{mode: phase, limit: limit, events: make([]pulseEvent, 0, len(plan)*2)}
		mode := "cache"
		if phase == "direct" {
			mode = "direct"
		}
		written := map[int]bool{}
		firstErr := ""
		sem := make(chan struct{}, limit)
		var wg sync.WaitGroup
		s.mu.Lock()
		s.run.Phase = phase
		rec.start = time.Now()
		s.pulse = rec
		s.mu.Unlock()
		add := func(i int, kind byte) {
			s.mu.Lock()
			rec.events = append(rec.events, pulseEvent{when: time.Since(rec.start), kind: kind, write: plan[i].write})
			if kind != 's' {
				s.run.Completed++
			}
			s.mu.Unlock()
		}
		timer := time.NewTimer(time.Hour)
		timer.Stop()
		for i := 0; i < len(plan) && ctx.Err() == nil; {
			now := time.Since(rec.start)
			if d := plan[i].due - now; d > 0 {
				timer.Reset(d)
				select {
				case <-timer.C:
				case <-ctx.Done():
				}
				continue
			}
			// At most a single timer quantum worth of work may be offered at once.
			// Slow workers never lower the target and late work is never replayed.
			grace := max(time.Millisecond, min(5*time.Millisecond, time.Second/time.Duration(max(1, cfg.RPS+cfg.Pulse.WriteRPS))))
			if cfg.RateMode != rateUnlimited && now-plan[i].due > grace {
				add(i, 'l')
				i++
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
					add(i, 'b')
					i++
					continue
				}
			}
			idx := i
			i++
			o := plan[idx]
			wg.Go(func() {
				defer func() { <-sem }()
				if ctx.Err() != nil {
					add(idx, 'l')
					return
				}
				add(idx, 's')
				s.mu.Lock()
				rec.peak = max(rec.peak, len(sem))
				s.mu.Unlock()
				r := s.pulseRequest(ctx, s.base, phaseNS, mode, cfg.View, o)
				stamp := time.Since(rec.start)
				if r.err == nil {
					if o.write {
						var ack struct {
							ID   int    `json:"id"`
							City string `json:"city"`
						}
						if json.Unmarshal(r.data, &ack) != nil || ack.ID != o.id || ack.City != "Pulse "+strconv.Itoa(o.id) || r.ops.Update != 1 || r.source != "write" {
							r.err = errors.New("write acknowledgment mismatch")
						}
					} else {
						h := sha256.Sum256(r.data)
						ref := refs[o.id]
						if h != ref.baseline && (cfg.Pulse.WriteRPS == 0 || h != ref.updated) {
							r.err = errors.New("profile contents differ from seeded or written value")
						}
					}
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				k := byte('c')
				if r.err != nil {
					k = 'e'
					if firstErr == "" {
						firstErr = r.err.Error()
					}
				} else if o.write {
					written[o.id] = true
				}
				rec.events = append(rec.events, pulseEvent{when: stamp, kind: k, write: o.write, latency: milliseconds(r.elapsed), source: r.source, ops: r.ops, observed: r.observed})
				s.run.Completed++
			})
		}
		timer.Stop()
		wg.Wait()
		s.mu.Lock()
		rec.end = time.Now()
		l, series, pr, lat := rec.snapshot()
		series.Partial = ctx.Err() != nil
		s.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		after, e := s.stats(ctx)
		if e != nil || after.PGUpdates == nil {
			return errors.New("PostgreSQL end counters unavailable")
		}
		pgWrites := *after.PGUpdates - *before.PGUpdates
		pr.PGUpdates = &pgWrites
		result := Result{Mode: phase, Requests: pr.Read.Sent + pr.Write.Sent, Success: l.Success, Errors: l.Errors, DurationMS: l.ElapsedMS, RPS: l.RPS, P50MS: percentile(lat, 50), P95MS: l.P95MS, P99MS: percentile(lat, 99), Hits: l.Hits, Misses: l.Misses, DBSelects: *after.AppSelects - *before.AppSelects, PGSelects: *after.PGSelects - *before.PGSelects, LatencyDistribution: summarizeLatency(lat), Pulse: &pr}
		result.PGWork, result.PGWorkIssue = pgWorkDelta(before.PGWork, after.PGWork, result.PGSelects)
		if l.Hits+l.Misses > 0 {
			result.HitRate = float64(l.Hits) / float64(l.Hits+l.Misses)
		}
		if result.DBSelects != int64(pr.Ops.Select) || result.PGSelects != int64(pr.Ops.Select) || pgWrites != int64(pr.Ops.Update) || pr.Missing > 0 || result.PGWorkIssue == "reset_or_eviction" || result.PGWorkIssue == "counter_decreased" || result.PGWorkIssue == "counter_inconsistent" {
			e = errors.New("phase operation counters disagree or are incomplete")
		} else if firstErr != "" {
			e = errors.New(firstErr)
		}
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
