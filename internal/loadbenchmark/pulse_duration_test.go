package loadbenchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTimedPulseSettings(t *testing.T) {
	for _, tc := range []struct{ read, write, seconds, want int }{{1, 0, 1, 1}, {0, 1, 1, 1}, {4, 2, 3, 18}, {10000, 2000, 60, 720000}} {
		cfg, err := (Settings{Requests: 999, RPS: tc.read, Pulse: &PulseSettings{WriteRPS: tc.write, Auto: true, DurationSec: tc.seconds}}).defaults()
		if err != nil || cfg.Requests != tc.want {
			t.Fatalf("settings %+v: cfg=%+v err=%v", tc, cfg, err)
		}
		c := newPulseCursor(cfg, trace(cfg))
		var r, w int
		var prev time.Duration
		for o, ok := c.next(); ok; o, ok = c.next() {
			if o.due < prev || o.due >= time.Duration(tc.seconds)*time.Second {
				t.Fatalf("bad due %v", o.due)
			}
			if o.write {
				if o.due != time.Duration(w)*time.Second/time.Duration(tc.write) {
					t.Fatal("write pace")
				}
				w++
			} else {
				if o.due != time.Duration(r)*time.Second/time.Duration(tc.read) {
					t.Fatal("read pace")
				}
				r++
			}
			prev = o.due
		}
		if r != tc.seconds*tc.read || w != tc.seconds*tc.write {
			t.Fatalf("counts %d/%d", r, w)
		}
	}
	for _, cfg := range []Settings{
		{RPS: 1, Pulse: &PulseSettings{DurationSec: -1}},
		{RPS: 1, Pulse: &PulseSettings{DurationSec: 61}},
		{RateMode: rateUnlimited, Pulse: &PulseSettings{DurationSec: 1}},
		{Pulse: &PulseSettings{DurationSec: 1}},
		{RPS: 10000, Pulse: &PulseSettings{DurationSec: 1}, AccessPattern: patternDistinct, ProfileCount: 10000},
	} {
		if _, err := cfg.defaults(); err == nil {
			t.Fatalf("accepted invalid %+v", cfg)
		}
	}
	legacy, err := (Settings{RPS: 1, Requests: 100, Pulse: &PulseSettings{Auto: true}}).defaults()
	if err != nil || legacy.Requests != 100 {
		t.Fatalf("legacy changed: %+v %v", legacy, err)
	}
	if p, err := (Settings{RPS: 10000, Pulse: &PulseSettings{DurationSec: 1}, AccessPattern: patternDistinct, ProfileCount: 100000}).defaults(); err != nil || len(trace(p)) != 10000 {
		t.Fatalf("valid larger population: %+v %v", p, err)
	}
}

// The synthetic handler implements the same protocol as the real profile
// service, with independent preparation reset, SQL counters and cache misses.
type timedFakeProfiles struct {
	mu               sync.Mutex
	values           map[int]string
	cache            map[string]bool
	selects, updates int
	delay            time.Duration
	rejectMeasured   bool
	missingCounters  bool
}

func (f *timedFakeProfiles) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/measure/") && f.delay > 0 {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(f.delay):
		}
	}
	if strings.HasPrefix(r.URL.Path, "/measure/") && f.rejectMeasured {
		if !f.missingCounters {
			for _, k := range []string{"Select", "Update", "Get", "Fill", "Invalidate"} {
				w.Header().Set("X-Pulse-"+k, "0")
			}
		}
		http.Error(w, "overloaded", http.StatusServiceUnavailable)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	path := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/control"), "/measure")
	if path == "/stats" {
		_ = json.NewEncoder(w).Encode(map[string]int{"app_selects": f.selects, "pg_selects": f.selects, "pg_updates": f.updates})
		return
	}
	if path == "/pulse/prepare" {
		f.values = map[int]string{}
		_ = json.NewEncoder(w).Encode(map[string]bool{"ready": true})
		return
	}
	id, err := strconv.Atoi(strings.TrimPrefix(path, "/pulse/profiles/"))
	if err != nil {
		http.Error(w, "bad path", 400)
		return
	}
	mode, ns := r.URL.Query().Get("mode"), r.URL.Query().Get("namespace")
	key := ns + "/" + strconv.Itoa(id)
	source := "direct"
	ops := PulseCounts{}
	if r.Method == http.MethodPut {
		source = "write"
		city := "Pulse " + strconv.Itoa(id)
		f.values[id] = city
		f.updates++
		ops.Update = 1
		if mode == "cache" {
			delete(f.cache, key)
			ops.Invalidate = 1
		}
	} else if mode == "cache" {
		ops.Get = 1
		if f.cache[key] {
			source = "hit"
		} else {
			source = "miss"
			f.cache[key] = true
			f.selects++
			ops.Select = 1
			ops.Fill = 1
		}
	} else {
		f.selects++
		ops.Select = 1
	}
	for k, n := range map[string]int{"Select": ops.Select, "Update": ops.Update, "Get": ops.Get, "Fill": ops.Fill, "Invalidate": ops.Invalidate} {
		w.Header().Set("X-Pulse-"+k, strconv.Itoa(n))
	}
	w.Header().Set("X-Profile-Source", source)
	city := f.values[id]
	if city == "" {
		city = "Paris"
	}
	_, _ = fmt.Fprintf(w, "{\"id\":%d,\"city\":%q}", id, city)
}
func startTimedFake(t *testing.T, payload string, delay time.Duration) (*Service, context.CancelFunc) {
	t.Helper()
	f := &timedFakeProfiles{cache: map[string]bool{}, delay: delay}
	return startPulseFake(t, payload, f)
}
func startPulseFake(t *testing.T, payload string, f *timedFakeProfiles) (*Service, context.CancelFunc) {
	t.Helper()
	h := httptest.NewServer(f)
	t.Cleanup(h.Close)
	svc, err := NewWithNetwork(h.URL+"/measure", h.URL+"/control", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	t.Cleanup(cancel)
	w := httptest.NewRecorder()
	svc.Handler(ctx).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(payload)))
	if w.Code != 202 {
		t.Fatalf("start: %d %s", w.Code, w.Body.String())
	}
	return svc, cancel
}
func intValue(n *int) int {
	if n == nil {
		return -1
	}
	return *n
}
func TestTimedPulseWaitsFullPhaseAndSeparatesWorkloads(t *testing.T) {
	svc, _ := startTimedFake(t, `{"requests":999,"rps":1,"pulse":{"duration_sec":1,"write_rps":1,"auto_concurrency":true}}`, 0)
	svc.Wait()
	got := svc.current()
	if got.State != "done" || got.Settings.Requests != 2 || got.Completed != 6 || got.Total != 6 || len(got.Results) != 3 || got.WorkloadPlan.PlannedReads != 1 || got.WorkloadPlan.PlannedWrites != 1 {
		t.Fatalf("bad run: %+v", got)
	}
	for _, r := range got.Results {
		if r.DurationMS < 1000 || r.Pulse.OfferedMS == nil || *r.Pulse.OfferedMS != 1000 {
			t.Fatalf("phase ended early %+v", r)
		}
		for _, o := range []PulseOp{r.Pulse.Read, r.Pulse.Write} {
			if intValue(o.Planned) != 1 || intValue(o.Scheduled) != 1 || o.Sent != 1 || intValue(o.Completed) != 1 || o.Success != 1 || o.Errors != 0 || o.Late != 0 || o.Capacity != 0 {
				t.Fatalf("wrong counters %+v", o)
			}
		}
		if r.Pulse.PGUpdates == nil || *r.Pulse.PGUpdates != 1 {
			t.Fatalf("write count not verified %+v", r)
		}
	}
}
func TestTimedPulseCancelInterruptsOfferDeadline(t *testing.T) {
	svc, _ := startTimedFake(t, `{"rps":1,"pulse":{"duration_sec":10,"write_rps":0,"auto_concurrency":true}}`, 0)
	limit := time.Now().Add(2 * time.Second)
	for svc.current().Phase != "direct" && time.Now().Before(limit) {
		time.Sleep(10 * time.Millisecond)
	}
	if svc.current().Phase != "direct" {
		t.Fatal("phase did not start")
	}
	start := time.Now()
	w := httptest.NewRecorder()
	svc.Handler(context.Background()).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/runs/"+svc.current().ID+"/cancel", nil))
	if w.Code != 202 {
		t.Fatalf("cancel returned %d", w.Code)
	}
	svc.Wait()
	if time.Since(start) > 2*time.Second {
		t.Fatal("cancellation waited for full timed interval")
	}
	run := svc.current()
	if run.State != "cancelled" || len(run.Series) != 1 || !run.Series[0].Partial {
		t.Fatalf("lost partial phase: %+v", run)
	}
}

func TestTimedPulseSaturationSettings(t *testing.T) {
	for _, enabled := range [][2]bool{{true, false}, {false, true}, {true, true}} {
		cfg, err := (Settings{Pulse: &PulseSettings{DurationSec: 1, SaturateRead: enabled[0], SaturateWrite: enabled[1], Auto: true}}).defaults()
		if err != nil || cfg.Requests != 0 || !cfg.Pulse.saturated() {
			t.Fatalf("saturation settings rejected: %+v %v", cfg, err)
		}
	}
	for _, cfg := range []Settings{
		{Pulse: &PulseSettings{SaturateRead: true}},
		{Pulse: &PulseSettings{DurationSec: 1, SaturateRead: true, WriteRPS: 1}},
		{RPS: 1, Pulse: &PulseSettings{DurationSec: 1, SaturateRead: true}},
		{Pulse: &PulseSettings{DurationSec: 1, SaturateRead: true}, AccessPattern: patternDistinct},
		{RateMode: rateUnlimited, Pulse: &PulseSettings{DurationSec: 1, SaturateRead: true}},
		{Concurrency: 1, Pulse: &PulseSettings{DurationSec: 1, SaturateRead: true, SaturateWrite: true}},
	} {
		if _, err := cfg.defaults(); err == nil {
			t.Fatalf("accepted invalid saturation %+v", cfg)
		}
	}
}
func TestTimedPulseSaturationRunsBothStreamsWithBoundedObservations(t *testing.T) {
	svc, _ := startTimedFake(t, `{"concurrency":4,"rps":0,"pulse":{"duration_sec":1,"saturate_read":true,"saturate_write":true}}`, 20*time.Millisecond)
	done := make(chan struct{})
	var polling sync.WaitGroup
	polling.Go(func() {
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				_ = svc.current()
			}
		}
	})
	svc.Wait()
	close(done)
	polling.Wait()
	got := svc.current()
	if got.State != "done" || got.Settings.Requests != 0 || got.Completed != 3000 || got.Total != 3000 || len(got.Results) != 3 || got.WorkloadPlan == nil || !got.WorkloadPlan.SaturationPool {
		t.Fatalf("bad saturated run: state=%s error=%s progress=%d/%d plan=%+v", got.State, got.Error, got.Completed, got.Total, got.WorkloadPlan)
	}
	for _, r := range got.Results {
		if r.DurationMS < 1000 || r.Pulse.OfferedMS == nil || *r.Pulse.OfferedMS != 1000 || r.Pulse.LatencyMethod != "histogram-upper-bound-v1" || r.Pulse.Peak > 4 {
			t.Fatalf("bad saturated phase %+v", r)
		}
		for _, o := range []PulseOp{r.Pulse.Read, r.Pulse.Write} {
			if o.Planned != nil || o.Sent < 1 || intValue(o.Scheduled) != o.Sent || intValue(o.Completed) != o.Success || o.Success != o.Sent || o.Errors+o.Late+o.Capacity != 0 || o.P95 == nil {
				t.Fatalf("wrong saturated counters %+v", o)
			}
		}
		if r.LatencyDistribution == nil || r.LatencyDistribution.SampleCount != r.Success || r.Pulse.PGUpdates == nil || *r.Pulse.PGUpdates != int64(r.Pulse.Write.Success) {
			t.Fatalf("bad verified saturated counters %+v", r)
		}
	}
}

func TestTimedPulseWriteOnlyDrainsAfterOfferDeadline(t *testing.T) {
	svc, _ := startTimedFake(t, `{"rps":0,"pulse":{"duration_sec":1,"write_rps":1,"auto_concurrency":true}}`, 1100*time.Millisecond)
	svc.Wait()
	got := svc.current()
	if got.State != "done" || len(got.Results) != 3 {
		t.Fatalf("write-only drain failed: %s %s", got.State, got.Error)
	}
	for _, r := range got.Results {
		if r.DurationMS < 1100 || r.DurationMS > 5000 || r.Pulse.OfferedMS == nil || *r.Pulse.OfferedMS != 1000 ||
			r.Pulse.Read.Sent != 0 || r.Pulse.Write.Success != 1 || r.Pulse.Write.Sent != 1 {
			t.Fatalf("offer deadline or drain incorrectly reported: %+v", r)
		}
	}
}
func TestTimedDistinctValidatesDeploymentPopulation(t *testing.T) {
	svc, err := New("http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.ConfigureProfileCount("10000"); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	svc.Handler(context.Background()).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(`{"profile_count":1000000,"access_pattern":"distinct","rps":10000,"pulse":{"duration_sec":1,"write_rps":0}}`)))
	if w.Code != 400 || svc.current().State != "idle" {
		t.Fatalf("forged population bypassed validation: %d %s", w.Code, w.Body.String())
	}
	if trace(Settings{ProfileCount: 3, Requests: 100, Seed: 42, AccessPattern: patternDistinct}) != nil {
		t.Fatal("invalid small-population trace must not panic or silently repeat")
	}
}

func TestPulseHistogramKeepsExactCDFAndBoundsPercentiles(t *testing.T) {
	var h pulseHistogram
	values := []float64{0, .123, .125, .12501, .25, .5, 1, 1.001, 2, 4, 8, 16, 32, 64, 100.02, 128, 256, 512, 1024, 2048, 4096, 8192, 9000}
	var first, second pulseHistogram
	for i, v := range values {
		h.add(v)
		if i%2 == 0 {
			first.add(v)
		} else {
			second.add(v)
		}
	}
	first.merge(second)
	want := summarizeLatency(values)
	for _, got := range []*LatencyDistribution{h.distribution(), first.distribution()} {
		if got.SampleCount != want.SampleCount || got.Overflow != want.Overflow || *got.MinMS != *want.MinMS || *got.MaxMS != *want.MaxMS {
			t.Fatalf("histogram totals differ: %+v", got)
		}
		for i, b := range got.Buckets {
			if b != want.Buckets[i] {
				t.Fatalf("CDF at %v differs: %+v vs %+v", b.LEMS, b, want.Buckets[i])
			}
		}
	}
	for _, p := range []int{50, 95, 99} {
		value := h.percentile(p)
		exact := percentile(values, p)
		if value < exact || value-exact > 10 {
			t.Fatalf("p%d upper edge %v excludes or grossly exceeds actual %v", p, value, exact)
		}
	}
	// Bins do not grow with the number of observations.
	initial := len(h.bins)
	for range 100000 {
		h.add(4.321)
	}
	if len(h.bins) != initial || h.n != uint64(len(values)+100000) {
		t.Fatal("unbounded histogram or missing samples")
	}
}
func TestAcrossQuantilesMatchesExactNearestRank(t *testing.T) {
	chunks := [][]float64{{0, .125, 1, 2, 2, 100}, {.001, .3, .3, 1, 4, 9, 10}, {}, {.025, 8, 1000}}
	var all []float64
	for _, c := range chunks {
		all = append(all, c...)
	}
	sort.Float64s(all)
	for rank := 1; rank <= len(all); rank++ {
		if got := acrossRank(chunks, len(all), rank); got != all[rank-1] {
			t.Fatalf("rank %d=%g want %g", rank, got, all[rank-1])
		}
	}
}
func BenchmarkPulseSnapshot720k(b *testing.B) {
	p := pulseRecorder{mode: "warm", start: time.Now(), duration: 60 * time.Second, plannedRead: 600000, plannedWrite: 120000, readRPS: 10000, writeRPS: 2000}
	for i := range 720000 {
		at := time.Duration(int64(i) * int64(time.Second) / 12000)
		p.record(pulseEvent{when: at, kind: 's', write: i%6 == 0})
		p.record(pulseEvent{when: at, kind: 'c', write: i%6 == 0, observed: true, latency: float64(i%10000) / 200})
	}
	p.end = p.start.Add(60 * time.Second)
	_ = p.capture() // clone once before timing, then prime sealed cache
	p.capture().snapshot(false)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p.capture().snapshot(false)
	}
}

func TestSaturationRejectionsWithCompleteEvidenceRemainMeasured(t *testing.T) {
	for _, missing := range []bool{false, true} {
		svc, _ := startPulseFake(t, `{"concurrency":2,"pulse":{"duration_sec":1,"saturate_read":true}}`, &timedFakeProfiles{cache: map[string]bool{}, delay: 20 * time.Millisecond, rejectMeasured: true, missingCounters: missing})
		svc.Wait()
		got := svc.current()
		if missing {
			if got.State != "error" || len(got.Results) != 1 || got.Results[0].Pulse.Missing == 0 {
				t.Fatalf("unattributed operations did not terminate: %+v", got)
			}
			continue
		}
		if got.State != "done" || len(got.Results) != 3 {
			t.Fatalf("known overload errors should not hide later stages: %s %s", got.State, got.Error)
		}
		for _, r := range got.Results {
			if r.Success != 0 || r.Errors == 0 || r.Pulse.Read.Errors != r.Pulse.Read.Sent || r.Pulse.Missing != 0 || r.PGSelects != 0 || r.Pulse.Read.P95 != nil {
				t.Fatalf("invalid overload evidence %+v", r)
			}
		}
	}
}

// A lost transport response is not a lost DB write. The fake server records
// selected work before a connection is closed, then the drain endpoint returns
// the server's independent accounting. The loader must verify written IDs.
func TestSaturationLostResponseReconcilesAllPhases(t *testing.T) {
	f := &timedFakeProfiles{cache: map[string]bool{}}
	var mu sync.Mutex
	var a PulseAccounting
	lostRead, lostWrite := false, false
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/control"), "/measure")
		switch path {
		case "/pulse/prepare":
			f.ServeHTTP(httptest.NewRecorder(), r)
			mu.Lock()
			a = PulseAccounting{}
			lostRead, lostWrite = false, false
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]bool{"ready": true, "accounting_v1": true})
			return
		case "/pulse/drain":
			mu.Lock()
			defer mu.Unlock()
			_ = json.NewEncoder(w).Encode(a)
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/measure/") {
			f.ServeHTTP(w, r)
			return
		}
		if r.URL.Query().Get("measured") != "1" {
			t.Error("measured accounting marker absent")
		}
		rr := httptest.NewRecorder()
		f.ServeHTTP(rr, r)
		write := r.Method == http.MethodPut
		mu.Lock()
		var lose bool
		if write {
			a.StartedWrite++
			a.CompletedWrite++
			id, _ := strconv.Atoi(strings.TrimPrefix(path, "/pulse/profiles/"))
			if !slices.Contains(a.WrittenIDs, id) {
				a.WrittenIDs = append(a.WrittenIDs, id)
			}
			lose = !lostWrite
			lostWrite = true
		} else {
			a.StartedRead++
			a.CompletedRead++
			lose = !lostRead
			lostRead = true
		}
		for k, ptr := range map[string]*int{"Select": &a.Ops.Select, "Update": &a.Ops.Update, "Get": &a.Ops.Get, "Fill": &a.Ops.Fill, "Invalidate": &a.Ops.Invalidate} {
			n, _ := strconv.Atoi(rr.Header().Get("X-Pulse-" + k))
			*ptr += n
		}
		a.SelectAttempts = a.Ops.Select
		a.UpdateAttempts = a.Ops.Update
		mu.Unlock()
		if lose {
			if write {
				conn, _, e := w.(http.Hijacker).Hijack()
				if e != nil {
					t.Error(e)
					return
				}
				_ = conn.Close()
				return
			}
			// Deliberately omit the response observation but preserve the completed
			// server operation. Avoid client GET automatic retry by responding with a
			// complete response lacking observation headers, as a proxy might do.
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		for k, vs := range rr.Header() {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(rr.Code)
		_, _ = w.Write(rr.Body.Bytes())
	}))
	defer h.Close()
	svc, e := NewWithNetwork(h.URL+"/measure", h.URL+"/control", "")
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	w := httptest.NewRecorder()
	svc.Handler(ctx).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(`{"concurrency":4,"pulse":{"duration_sec":1,"saturate_read":true,"saturate_write":true}}`)))
	if w.Code != 202 {
		t.Fatal(w.Body.String())
	}
	svc.Wait()
	run := svc.current()
	if run.State != "done" || len(run.Results) != 3 {
		t.Fatalf("run state=%s results=%d error=%s", run.State, len(run.Results), run.Error)
	}
	for _, r := range run.Results {
		p := r.Pulse
		if p.Missing != 2 || p.Accounting == nil || !p.Accounting.Verified || p.Accounting.Ops.Update <= p.Ops.Update || p.Accounting.WrittenKeys != p.Verified || p.Accounting.WriteTransportErrors != 1 || len(p.Accounting.WrittenIDs) > 0 {
			t.Fatalf("bad recovered result %+v", p)
		}
	}
}
func TestPulseAccountingRejectsUncertainWritesAndCounterMismatch(t *testing.T) {
	p := PulseResult{PulseWindow: PulseWindow{Read: PulseOp{Sent: 10, Success: 8, Errors: 2}, Write: PulseOp{Sent: 10, Success: 8, Errors: 2}, Ops: PulseCounts{Select: 8, Update: 8}}}
	a := PulseAccounting{StartedRead: 10, CompletedRead: 10, FailedRead: 1, StartedWrite: 10, CompletedWrite: 10, FailedWrite: 1, SelectAttempts: 10, UpdateAttempts: 10, Ops: PulseCounts{Select: 9, Update: 9}, WrittenIDs: []int{2}}
	if e := a.reconcile(p, 10, 9, 9); e != nil {
		t.Fatal(e)
	}
	if e := a.reconcile(p, 10, 9, 10); e == nil {
		t.Fatal("uncertain committed write accepted")
	}
	if e := a.reconcile(p, 10, 11, 9); e == nil {
		t.Fatal("outside SQL attempts accepted")
	}
	a.CompletedRead = 9
	if e := a.reconcile(p, 10, 9, 9); e == nil {
		t.Fatal("undrained phase accepted")
	}
}

func TestPulseWakeQuantumPreservesDueTraceAndDeadline(t *testing.T) {
	cfg, e := (Settings{RPS: 10000, Pulse: &PulseSettings{DurationSec: 1, WriteRPS: 2000}}).defaults()
	if e != nil {
		t.Fatal(e)
	}
	c := newPulseCursor(cfg, trace(cfg))
	var prev time.Duration
	wakes := map[time.Duration]bool{}
	for o, ok := c.next(); ok; o, ok = c.next() {
		w := pulseWake(o.due, time.Second, 12000)
		if w < o.due || w-o.due >= time.Millisecond || w >= time.Second || w < prev {
			t.Fatalf("invalid wake %v due %v prev %v", w, o.due, prev)
		}
		wakes[w] = true
		prev = w
	}
	if len(wakes) > 1020 {
		t.Fatalf("too many wakeups %d", len(wakes))
	}
	if pulseWake(500*time.Millisecond, time.Second, 2) != 500*time.Millisecond || pulseGrace(12000) != 5*time.Millisecond {
		t.Fatal("low rate or grace changed")
	}
}

func TestAutomaticSaturationAdaptiveTelemetryReconciles(t *testing.T) {
	svc, _ := startTimedFake(t, `{"pulse":{"duration_sec":2,"saturate_read":true,"saturate_write":true,"auto_concurrency":true}}`, 5*time.Millisecond)
	done := make(chan struct{})
	var polling sync.WaitGroup
	polling.Go(func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				_ = svc.current()
			}
		}
	})
	svc.Wait()
	close(done)
	polling.Wait()
	run := svc.current()
	if run.State != "done" || len(run.Results) != 3 {
		t.Fatalf("adaptive run failed: %s %s", run.State, run.Error)
	}
	for _, r := range run.Results {
		p := r.Pulse
		if p.Adaptive == nil || p.Adaptive.Policy != pulseAdaptivePolicy {
			t.Fatal("adaptive evidence missing")
		}
		for _, lane := range []struct {
			windows        []PulseAdaptiveWindow
			op             PulseOp
			first, ceiling int
		}{{p.Adaptive.Read, p.Read, 16, 192}, {p.Adaptive.Write, p.Write, 8, 64}} {
			if len(lane.windows) < 2 || lane.windows[0].Limit != lane.first {
				t.Fatalf("invalid initial lane %+v", lane.windows)
			}
			var successes, failures int
			for _, w := range lane.windows {
				if w.Limit < 1 || w.NextLimit > lane.ceiling || w.PeakInFlight > lane.ceiling || w.EndMS < w.StartMS {
					t.Fatalf("invalid adaptive bounds %+v", w)
				}
				successes += w.Success
				failures += w.Errors
			}
			if successes != lane.op.Success || failures != lane.op.Errors {
				t.Fatalf("adaptive completions %d/%d vs recorder %d/%d", successes, failures, lane.op.Success, lane.op.Errors)
			}
		}
	}
}

func TestPulseDependencyAccountingRejectsInvalidEvidenceWithoutWeakeningLegacy(t *testing.T) {
	p := PulseResult{PulseWindow: PulseWindow{Read: PulseOp{Sent: 2, Success: 1, Errors: 1}, Write: PulseOp{Sent: 1, Errors: 1}, Ops: PulseCounts{Select: 1}}}
	baseline := PulseAccounting{StartedRead: 2, CompletedRead: 2, FailedRead: 1, StartedWrite: 1, CompletedWrite: 1, FailedWrite: 1, SelectAttempts: 1, Ops: PulseCounts{Select: 1}}
	if e := baseline.reconcile(p, 1, 1, 0); e != nil {
		t.Fatalf("legacy evidence rejected: %v", e)
	}
	for _, tc := range []struct {
		json string
		want bool
	}{
		{`{"dependency_error_version":"dependency-v1","dependency_errors":[{"operation":"read","stage":"cache_get","cause":"grpc_unavailable","count":1},{"operation":"write","stage":"db_update","cause":"deadline","count":1}]}`, true},
		{`{"dependency_error_version":"dependency-v1","dependency_errors":[{"operation":"read","stage":"cache_get","cause":"grpc_unavailable","count":1}]}`, false},
		{`{"dependency_error_version":"dependency-v1","dependency_errors":[{"operation":"read","stage":"unbounded-server-secret","cause":"grpc_unavailable","count":1},{"operation":"write","stage":"db_update","cause":"deadline","count":1}]}`, false},
		{`{"dependency_error_version":"dependency-v1","dependency_errors":[{"operation":"read","stage":"cache_get","cause":"grpc_unavailable","count":1},{"operation":"read","stage":"cache_get","cause":"grpc_unavailable","count":1}]}`, false},
		{`{"dependency_error_version":"unknown"}`, false},
	} {
		a := baseline
		if e := json.Unmarshal([]byte(tc.json), &a); e != nil {
			t.Fatal(e)
		}
		e := a.reconcile(p, 1, 1, 0)
		if (e == nil) != tc.want {
			t.Fatalf("%s reconcile=%v want valid=%v", tc.json, e, tc.want)
		}
	}
}
