package loadbenchmark

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OraCache/oracache/internal/profiledemo"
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

// PulseAccounting separates server-observed work from response headers.
// A missing response does not imply the server did no work.
type PulsePoolStats struct {
	MaxOpen   int     `json:"max_open_connections"`
	Open      int     `json:"open_connections"`
	InUse     int     `json:"in_use"`
	WaitCount int64   `json:"wait_count"`
	WaitMS    float64 `json:"wait_ms"`
}
type PulseAccounting struct {
	Verified               bool                               `json:"verified"`
	WrittenKeys            int                                `json:"written_keys"`
	Pool                   *PulsePoolStats                    `json:"pool,omitempty"`
	ReadTimeouts           int                                `json:"read_timeouts"`
	WriteTimeouts          int                                `json:"write_timeouts"`
	ReadTransportErrors    int                                `json:"read_transport_errors"`
	WriteTransportErrors   int                                `json:"write_transport_errors"`
	ReadHTTPErrors         int                                `json:"read_http_errors"`
	WriteHTTPErrors        int                                `json:"write_http_errors"`
	StartedRead            int                                `json:"started_read"`
	StartedWrite           int                                `json:"started_write"`
	CompletedRead          int                                `json:"completed_read"`
	CompletedWrite         int                                `json:"completed_write"`
	FailedRead             int                                `json:"failed_read"`
	FailedWrite            int                                `json:"failed_write"`
	IntegrityFailures      int                                `json:"integrity_failures"`
	ResponseWriteErrors    int                                `json:"response_write_errors"`
	SelectAttempts         int                                `json:"select_attempts"`
	UpdateAttempts         int                                `json:"update_attempts"`
	Ops                    PulseCounts                        `json:"ops"`
	WrittenIDs             []int                              `json:"written_ids,omitempty"`
	DependencyErrorVersion string                             `json:"dependency_error_version,omitempty"`
	DependencyErrors       []profiledemo.PulseDependencyError `json:"dependency_errors,omitempty"`
}

func (a PulseAccounting) reconcile(p PulseResult, attempts, pgSelects, pgWrites int64) error {
	if !profiledemo.ValidatePulseDependencyErrors(a.DependencyErrorVersion, a.DependencyErrors, a.FailedRead, a.FailedWrite) {
		return errors.New("phase dependency error accounting is incomplete or invalid")
	}
	if a.IntegrityFailures != 0 {
		return errors.New("server reported profile integrity failure")
	}
	if a.StartedRead < 0 || a.StartedWrite < 0 || a.StartedRead != a.CompletedRead || a.StartedWrite != a.CompletedWrite || a.StartedRead > p.Read.Sent || a.StartedWrite > p.Write.Sent || a.FailedRead < 0 || a.FailedRead > a.CompletedRead || a.FailedWrite < 0 || a.FailedWrite > a.CompletedWrite || a.CompletedRead-a.FailedRead < p.Read.Success || a.CompletedWrite-a.FailedWrite < p.Write.Success || a.ResponseWriteErrors < 0 || a.ResponseWriteErrors > a.CompletedRead+a.CompletedWrite || a.SelectAttempts < 0 || a.UpdateAttempts < 0 || a.SelectAttempts > a.StartedRead || a.UpdateAttempts > a.StartedWrite || a.Ops.Select < 0 || a.Ops.Update < 0 || a.Ops.Get < 0 || a.Ops.Fill < 0 || a.Ops.Invalidate < 0 || a.Ops.Select > a.SelectAttempts || a.Ops.Update > a.UpdateAttempts || int64(a.SelectAttempts) != attempts || pgSelects < int64(a.Ops.Select) || pgSelects > int64(a.SelectAttempts) || pgWrites != int64(a.Ops.Update) || (a.Ops.Update > 0 && len(a.WrittenIDs) == 0) || len(a.WrittenIDs) > a.Ops.Update || p.Ops.Select > a.Ops.Select || p.Ops.Update > a.Ops.Update || p.Ops.Get > a.Ops.Get || p.Ops.Fill > a.Ops.Fill || p.Ops.Invalidate > a.Ops.Invalidate {
		return errors.New("phase server operation accounting disagrees or writes are uncertain")
	}
	return nil
}

type PulseAdaptiveResult struct {
	Policy string                `json:"policy"`
	Read   []PulseAdaptiveWindow `json:"read,omitempty"`
	Write  []PulseAdaptiveWindow `json:"write,omitempty"`
}
type PulseResult struct {
	PulseWindow
	Peak          int                  `json:"peak_in_flight"`
	Limit         int                  `json:"limit"`
	Verified      int                  `json:"verified_writes"`
	PGUpdates     *int64               `json:"pg_updates,omitempty"`
	OfferedMS     *float64             `json:"offered_ms,omitempty"`
	LatencyMethod string               `json:"latency_method,omitempty"`
	Accounting    *PulseAccounting     `json:"accounting,omitempty"`
	Adaptive      *PulseAdaptiveResult `json:"adaptive,omitempty"`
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

// Pulse keeps exact due timestamps and ordering, but groups timer wakeups at
// high fixed rates. At most one millisecond of intentional lateness is added.
// The last millisecond is exempt so no due slot is rounded onto the deadline.
func pulseWake(due, duration time.Duration, rate int) time.Duration {
	if rate < 1000 || due == 0 || duration > 0 && duration-due <= time.Millisecond {
		return due
	}
	return ((due + time.Millisecond - 1) / time.Millisecond) * time.Millisecond
}
func pulseGrace(rate int) time.Duration {
	if rate >= 1000 {
		return 5 * time.Millisecond
	}
	return max(time.Millisecond, min(5*time.Millisecond, time.Second/time.Duration(max(1, rate))))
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
	failure   string
	elapsed   time.Duration
	err       error
}

func (s *Service) pulseRequest(ctx context.Context, base, ns, mode, view string, o pulseOffer, measured ...bool) pulseResponse {
	method := "GET"
	if o.write {
		method = "PUT"
	}
	req, e := http.NewRequestWithContext(ctx, method, fmt.Sprintf("%s/pulse/profiles/%d?namespace=%s&view=%s&mode=%s", base, o.id, ns, view, mode), nil)
	if e != nil {
		return pulseResponse{err: e}
	}
	client := s.client
	if len(measured) > 0 && measured[0] {
		q := req.URL.Query()
		q.Set("measured", "1")
		req.URL.RawQuery = q.Encode()
		c := *s.client
		c.Timeout = 7 * time.Second
		client = &c
	}
	t := time.Now()
	res, e := client.Do(req)
	if e != nil {
		var ne net.Error
		reason := "transport"
		if errors.As(e, &ne) && ne.Timeout() {
			reason = "timeout"
		}
		return pulseResponse{err: e, failure: reason, elapsed: time.Since(t)}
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
	if e != nil {
		var ne net.Error
		out.failure = "transport"
		if errors.As(e, &ne) && ne.Timeout() {
			out.failure = "timeout"
		}
	}
	if len(data) > 65536 {
		out.integrity = true
	}
	if !out.observed || len(data) > 65536 || res.StatusCode != 200 {
		out.err = fmt.Errorf("profile %s returned HTTP %d or missing counters", method, res.StatusCode)
		out.failure = "http"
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
func (s *Service) preparePulse(ctx context.Context, ns, view string) (bool, error) {
	req, e := http.NewRequestWithContext(ctx, "POST", s.control+"/pulse/prepare?namespace="+ns+"&view="+view, nil)
	if e != nil {
		return false, e
	}
	r, e := s.client.Do(req)
	if e != nil {
		return false, e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return false, fmt.Errorf("prepare HTTP %d", r.StatusCode)
	}
	var capability struct {
		Accounting bool `json:"accounting_v1"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 1024)).Decode(&capability)
	return capability.Accounting, nil
}
func (s *Service) drainPulse(ctx context.Context, ns string) (PulseAccounting, error) {
	req, e := http.NewRequestWithContext(ctx, "POST", s.control+"/pulse/drain?namespace="+ns, nil)
	if e != nil {
		return PulseAccounting{}, e
	}
	c := *s.client
	c.Timeout = 7 * time.Second
	r, e := c.Do(req)
	if e != nil {
		return PulseAccounting{}, e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return PulseAccounting{}, fmt.Errorf("phase drain HTTP %d", r.StatusCode)
	}
	var a PulseAccounting
	if e = json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&a); e != nil {
		return PulseAccounting{}, errors.New("invalid phase accounting response")
	}
	if !profiledemo.ValidatePulseDependencyErrors(a.DependencyErrorVersion, a.DependencyErrors, a.FailedRead, a.FailedWrite) {
		return PulseAccounting{}, errors.New("invalid phase dependency error evidence")
	}
	return a, nil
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
		accounted, e := s.preparePulse(ctx, phaseNS, cfg.View)
		if e != nil {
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
		if phase == "warm" {
			s.waitWarmPreparation(ctx)
			if err := ctx.Err(); err != nil {
				return err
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
		var failureCounts PulseAccounting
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
		perform := func(o pulseOffer, lane *pulseAdaptiveLane) bool {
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
			r := s.pulseRequest(ctx, s.base, phaseNS, mode, cfg.View, o, accounted)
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
			if lane != nil {
				defer lane.release(r.elapsed, r.err != nil)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			inFlight--
			k := byte('c')
			if r.err != nil {
				k = 'e'
				switch r.failure {
				case "timeout":
					if o.write {
						failureCounts.WriteTimeouts++
					} else {
						failureCounts.ReadTimeouts++
					}
				case "transport":
					if o.write {
						failureCounts.WriteTransportErrors++
					} else {
						failureCounts.ReadTransportErrors++
					}
				case "http":
					if o.write {
						failureCounts.WriteHTTPErrors++
					} else {
						failureCounts.ReadHTTPErrors++
					}
				}
				if firstErr == "" {
					firstErr = r.err.Error()
				}
				// A failed PUT reporting an UPDATE may have committed without
				// a verified acknowledgement; never continue on that evidence.
				if firstIntegrity == "" && (r.integrity || !accounted && o.write && r.ops.Update > 0) {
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
		var adaptiveDone chan struct{}
		var readLane, writeLane *pulseAdaptiveLane
		if saturated {
			var readIndex, writeIndex atomic.Uint64
			readSlots, writeSlots := pulseSaturationSlots(cfg.Pulse, limit)
			offerCtx, finishOffer := context.WithDeadline(ctx, rec.start.Add(duration))
			defer finishOffer()
			if cfg.Pulse.Auto {
				if readSlots > 0 {
					readLane = newPulseAdaptiveLane(readSlots, 16)
				}
				if writeSlots > 0 {
					writeLane = newPulseAdaptiveLane(writeSlots, 8)
				}
				s.mu.Lock()
				rec.adaptive = &PulseAdaptiveResult{Policy: pulseAdaptivePolicy}
				s.mu.Unlock()
				adaptiveDone = make(chan struct{})
				go func() {
					defer close(adaptiveDone)
					tick := time.NewTicker(500 * time.Millisecond)
					defer tick.Stop()
					for {
						select {
						case <-offerCtx.Done():
							return
						case <-tick.C:
							elapsed := time.Since(rec.start)
							var rd, wr *PulseAdaptiveWindow
							if readLane != nil {
								w := readLane.tick(elapsed)
								rd = &w
							}
							if writeLane != nil {
								w := writeLane.tick(elapsed)
								wr = &w
							}
							s.mu.Lock()
							if rd != nil {
								rec.adaptive.Read = append(rec.adaptive.Read, *rd)
							}
							if wr != nil {
								rec.adaptive.Write = append(rec.adaptive.Write, *wr)
							}
							s.mu.Unlock()
						}
					}
				}()
			}
			for _, lane := range []struct {
				write bool
				slots int
				index *atomic.Uint64
				pool  *pulseAdaptiveLane
			}{{false, readSlots, &readIndex, readLane}, {true, writeSlots, &writeIndex, writeLane}} {
				for range lane.slots {
					wg.Go(func() {
						for offerCtx.Err() == nil {
							if lane.pool != nil && !lane.pool.acquire(offerCtx) {
								return
							}
							i := lane.index.Add(1) - 1
							if !perform(pulseOffer{id: ids[i%uint64(len(ids))], write: lane.write}, lane.pool) {
								if lane.pool != nil {
									lane.pool.abandon()
								}
								return
							}
						}
					})
				}
			}

		} else {
			cursor := newPulseCursor(cfg, ids)
			for o, ok := cursor.next(); ok && ctx.Err() == nil; o, ok = cursor.next() {
				if d := pulseWake(o.due, duration, cfg.RPS+cfg.Pulse.WriteRPS) - time.Since(rec.start); d > 0 {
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
				grace := pulseGrace(cfg.RPS + cfg.Pulse.WriteRPS)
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
					perform(o, nil)
				})
			}
		}
		// The requested duration is the full offered interval, even at 1 RPS
		// (last due is at t=0). Measured requests have a bounded HTTP timeout;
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
		if adaptiveDone != nil {
			<-adaptiveDone
			elapsed := time.Since(rec.start)
			var rd, wr *PulseAdaptiveWindow
			if readLane != nil {
				w := readLane.finish(elapsed)
				rd = &w
			}
			if writeLane != nil {
				w := writeLane.finish(elapsed)
				wr = &w
			}
			s.mu.Lock()
			if rd != nil {
				rec.adaptive.Read = append(rec.adaptive.Read, *rd)
			}
			if wr != nil {
				rec.adaptive.Write = append(rec.adaptive.Write, *wr)
			}
			s.mu.Unlock()
		}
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
		var accountingErr error
		if accounted {
			var a PulseAccounting
			a, accountingErr = s.drainPulse(ctx, phaseNS)
			if accountingErr == nil {
				a.ReadTimeouts = failureCounts.ReadTimeouts
				a.WriteTimeouts = failureCounts.WriteTimeouts
				a.ReadTransportErrors = failureCounts.ReadTransportErrors
				a.WriteTransportErrors = failureCounts.WriteTransportErrors
				a.ReadHTTPErrors = failureCounts.ReadHTTPErrors
				a.WriteHTTPErrors = failureCounts.WriteHTTPErrors
				pr.Accounting = &a
			}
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
		if accounted && accountingErr == nil {
			accountingErr = pr.Accounting.reconcile(pr, result.DBSelects, result.PGSelects, pgWrites)
			if accountingErr == nil {
				serverWritten := map[int]bool{}
				for _, id := range pr.Accounting.WrittenIDs {
					if serverWritten[id] {
						accountingErr = errors.New("duplicate server written ID")
						break
					}
					serverWritten[id] = true
					if _, ok := refs[id]; !ok {
						accountingErr = errors.New("server reported unknown written ID")
						break
					}
					written[id] = true
				}
				// The detailed response totals and Missing remain unchanged; server evidence
				// is kept separately. Never silently rewrite the recorded client telemetry.
				for id := range written {
					if !serverWritten[id] {
						accountingErr = errors.New("acknowledged write absent from server ledger")
						break
					}
				}
				pr.Accounting.WrittenKeys = len(pr.Accounting.WrittenIDs)
				pr.Accounting.WrittenIDs = nil
			}
		}
		if pr.Accounting != nil {
			pr.Accounting.WrittenIDs = nil
		}
		if accountingErr != nil {
			e = accountingErr
		} else if (!accounted && (result.DBSelects != int64(pr.Ops.Select) || result.PGSelects != int64(pr.Ops.Select) || pgWrites != int64(pr.Ops.Update) || pr.Missing > 0)) || result.PGWorkIssue == "reset_or_eviction" || result.PGWorkIssue == "counter_decreased" || result.PGWorkIssue == "counter_inconsistent" {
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
				if pr.Accounting != nil {
					pr.Accounting.Verified = true
				}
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
