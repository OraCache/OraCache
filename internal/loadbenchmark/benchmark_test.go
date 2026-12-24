package loadbenchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTraceReproducible(t *testing.T) {
	settings := Settings{Requests: 5000, Seed: 42}
	a, b := trace(settings), trace(settings)
	if !slices.Equal(a, b) {
		t.Fatal("trace is not reproducible")
	}
	hot := 0
	for _, id := range a {
		if id < 2 || id > 10000 {
			t.Fatalf("invalid id %d", id)
		}
		if id <= 101 {
			hot++
		}
	}
	if hot < 3750 || hot > 4250 {
		t.Fatalf("unexpected hot-key share %d", hot)
	}
	settings.Seed++
	if slices.Equal(a, trace(settings)) {
		t.Fatal("seed did not change trace")
	}
}

func TestSettingsBounds(t *testing.T) {
	for _, settings := range []Settings{{Requests: 99}, {Requests: 5001}, {Concurrency: 33}, {Concurrency: -1}, {RPS: 19}, {RPS: 10001}, {View: "invalid"}, {AccessPattern: "unknown"}, {RateMode: "turbo"}, {RateMode: rateUnlimited, RPS: 200}, {RateMode: rateUnlimited, RPS: -1}, {RateMode: rateUnlimited, Concurrency: 33}} {
		if _, err := settings.defaults(); err == nil {
			t.Errorf("accepted %+v", settings)
		}
	}
	defaults, err := (Settings{}).defaults()
	if err != nil || !reflect.DeepEqual(defaults, Settings{Requests: 1000, Concurrency: 8, RPS: 200, Seed: 42, View: "basic", RateMode: rateFixed, Scenario: "read", AccessPattern: patternHot}) {
		t.Fatalf("defaults: %+v %v", defaults, err)
	}
	maximum, err := (Settings{RateMode: rateUnlimited, Requests: 5000, Concurrency: 32}).defaults()
	if err != nil || maximum.RPS != 0 || maximum.RateMode != rateUnlimited {
		t.Fatalf("unlimited defaults: %+v %v", maximum, err)
	}
	explicit, err := (Settings{RateMode: rateFixed, RPS: 20}).defaults()
	if err != nil || explicit.RPS != 20 {
		t.Fatalf("fixed settings: %+v %v", explicit, err)
	}
}

type fakeProfiles struct {
	mu            sync.Mutex
	cache         map[string]bool
	selects       int
	wrongData     bool
	wrongCounter  bool
	wantView      string
	includePGWork bool
	resetPGWorkAt int
	statsCalls    int
}

func (f *fakeProfiles) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/stats" {
		f.statsCalls++
		pg := f.selects
		if f.wrongCounter {
			pg = f.selects * 2
		}
		result := map[string]any{"app_selects": f.selects, "pg_selects": pg}
		if f.includePGWork {
			epoch := "epoch"
			if f.resetPGWorkAt > 0 && f.statsCalls >= f.resetPGWorkAt {
				epoch = "reset"
			}
			result["pg_work"] = map[string]any{"execution_ms": float64(pg) * .5, "shared_blks_hit": pg * 4, "shared_blks_read": pg, "rows": pg, "temp_blks_read": 0, "temp_blks_written": 0, "stats_reset": epoch, "dealloc": 0}
		}
		_ = json.NewEncoder(w).Encode(result)
		return
	}
	expected := f.wantView
	if expected == "" {
		expected = "basic"
	}
	if r.URL.Query().Get("view") != expected {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	mode := r.URL.Query().Get("mode")
	key := r.URL.Query().Get("namespace") + r.URL.Path
	source, queries := "direct", 1
	if mode == "cache" {
		source = "miss"
		if f.cache[key] {
			source, queries = "hit", 0
		}
		f.cache[key] = true
	}
	f.selects += queries
	w.Header().Set("X-Profile-Source", source)
	w.Header().Set("X-DB-Queries", fmt.Sprint(queries))
	body := fmt.Sprintf("{\"profile\":%q}", r.URL.Path)
	if f.wrongData && mode == "cache" {
		body = "{}"
	}
	_, _ = w.Write([]byte(body))
}

func sampleRun(t *testing.T, profiles *fakeProfiles) Run {
	t.Helper()
	target := httptest.NewServer(profiles)
	t.Cleanup(target.Close)
	svc, err := New(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	payload := `{"requests":100,"rps":500,"concurrency":4,"seed":42}`
	if profiles.wantView != "" {
		payload = fmt.Sprintf(`{"requests":100,"rps":500,"concurrency":4,"seed":42,"view":%q}`, profiles.wantView)
	}
	req := httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(payload))
	w := httptest.NewRecorder()
	svc.Handler(ctx).ServeHTTP(w, req)
	if w.Code != 202 {
		t.Fatalf("start: %d %s", w.Code, w.Body.String())
	}
	busy := httptest.NewRecorder()
	svc.Handler(ctx).ServeHTTP(busy, httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader("{}")))
	if busy.Code != 409 {
		t.Fatalf("busy: %d", busy.Code)
	}
	svc.Wait()
	result := svc.current()
	return result
}

func TestBenchmarkCorrectness(t *testing.T) {
	f := &fakeProfiles{cache: map[string]bool{}}
	first := sampleRun(t, f)
	if first.State != "done" || len(first.Results) != 3 || first.Completed != first.Total {
		t.Fatalf("unexpected run %+v", first)
	}
	if first.ID == "" || first.StartedAt == "" || first.FinishedAt == "" || len(first.Series) != 3 {
		t.Fatalf("run identity or phase series missing: %+v", first)
	}
	for i, result := range first.Results {
		series := first.Series[i]
		var success, failed, hits, misses int
		var selects int64
		for _, window := range series.Windows {
			success += window.Success
			failed += window.Errors
			hits += window.Hits
			misses += window.Misses
			selects += window.ResponseSelects
		}
		if series.Mode != result.Mode || series.Partial || success != result.Success || failed != result.Errors || hits != result.Hits || misses != result.Misses || selects != result.DBSelects {
			t.Fatalf("timeline diverges from final result: %+v vs %+v", series, result)
		}
	}
	r := first.Results
	if r[0].DBSelects != 100 || r[0].PGSelects != 100 || r[1].Misses < 1 || r[1].Misses >= 100 || r[2].Hits != 100 || r[2].DBSelects != 0 || r[2].PGSelects != 0 {
		t.Fatalf("wrong comparison %+v", r)
	}
	for _, v := range r {
		d := v.LatencyDistribution
		if d == nil || d.SampleCount != v.Success || d.Buckets[len(d.Buckets)-1].Cumulative+d.Overflow != v.Success || *d.MinMS > v.P50MS || *d.MaxMS < v.P99MS {
			t.Fatalf("invalid distribution for completed phase: %+v", v)
		}
		if v.Success != 100 || v.Errors != 0 || v.P50MS <= 0 || v.P95MS < v.P50MS || v.P99MS < v.P95MS || v.RPS <= 0 {
			t.Errorf("invalid metrics %+v", v)
		}
	}
	second := sampleRun(t, f)
	if second.State != "done" || second.Results[1].Misses != first.Results[1].Misses {
		t.Fatalf("cold namespace reused: %+v", second)
	}
}

func TestBenchmarkRejectsDifferentPayload(t *testing.T) {
	run := sampleRun(t, &fakeProfiles{cache: map[string]bool{}, wrongData: true})
	if run.State != "error" || len(run.Results) != 2 || run.Results[1].Errors != 100 {
		t.Fatalf("mismatch not detected: %+v", run)
	}
	d := run.Results[1].LatencyDistribution
	if d == nil || d.SampleCount != 0 || d.MinMS != nil || d.MaxMS != nil {
		t.Fatalf("invalid responses must not enter latency distribution: %+v", d)
	}
}

func TestBenchmarkRejectsPollutedCounters(t *testing.T) {
	run := sampleRun(t, &fakeProfiles{cache: map[string]bool{}, wrongCounter: true})
	if run.State != "error" || len(run.Results) != 1 || run.Results[0].PGSelects == run.Results[0].DBSelects {
		t.Fatalf("counter mismatch not detected: %+v", run)
	}
}

func TestOverviewViewUsedThroughout(t *testing.T) {
	run := sampleRun(t, &fakeProfiles{cache: map[string]bool{}, wantView: "overview"})
	if run.State != "done" || run.Settings.View != "overview" || len(run.Results) != 3 {
		t.Fatalf("overview workload: %+v", run)
	}
}

func TestLiveMeasurementsSnapshot(t *testing.T) {
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	svc.run = Run{State: "running", Phase: "warming_db"}
	svc.done = make(chan struct{})
	svc.progress(sample{elapsed: time.Millisecond}, false, true)
	if snap := svc.current(); snap.Live != nil || snap.Completed != 1 {
		t.Fatalf("unmeasured warmup published live: %+v", snap)
	}
	svc.phase("direct")
	start := time.Now().Add(-time.Second)
	svc.beginMeasurement(start, 100)
	zero := svc.current()
	if zero.Live == nil || zero.Live.Mode != "direct" || zero.Live.Completed != 0 || zero.Live.P95MS != 0 {
		t.Fatalf("initial live snapshot %+v", zero.Live)
	}
	svc.progress(sample{elapsed: time.Millisecond}, true, true)
	svc.progress(sample{elapsed: 3 * time.Millisecond}, true, true)
	svc.progress(sample{elapsed: 10 * time.Millisecond}, true, false)
	svc.progress(sample{err: context.DeadlineExceeded}, true, true)
	svc.endMeasurement(start.Add(time.Second))
	snap := svc.current()
	got := snap.Live
	if got == nil || got.Completed != 4 || got.Success != 2 || got.Errors != 2 || got.P95MS != 3 || got.ElapsedMS != 1000 || got.RPS != 4 || snap.Completed != 5 {
		t.Fatalf("unexpected live snapshot: %+v, completed=%d", got, snap.Completed)
	}
	if len(snap.Series) != 1 || !snap.Series[0].Partial || len(snap.Series[0].Windows) != 1 || snap.Series[0].Windows[0].Completed != 4 {
		t.Fatalf("wrong cumulative interval snapshot: %+v", snap.Series)
	}
	got.Success = 20
	if svc.current().Live.Success != 2 {
		t.Fatal("snapshot aliased live state")
	}
	svc.phase("cold")
	if svc.current().Live != nil {
		t.Fatal("previous phase not cleared")
	}
	svc.beginMeasurement(time.Now(), 100)
	svc.finish(context.Canceled)
	if result := svc.current(); result.Live != nil || result.State != "error" {
		t.Fatalf("error state %+v", result)
	}
}

// A gated HTTP handler proves queued work is bounded and immediately
// dispatched after a slot frees. No expected wall-clock RPS is hardcoded.
func TestUnlimitedRefillsAndCancels(t *testing.T) {
	entered := make(chan struct{}, 10)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-release:
			w.Header().Set("X-Profile-Source", "direct")
			w.Header().Set("X-DB-Queries", "1")
			_, _ = w.Write([]byte("{}"))
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	svc, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := (Settings{RateMode: rateUnlimited, Requests: 100, Concurrency: 3}).defaults()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	svc.phase("direct")
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.play(ctx, settings, []int{1, 2, 3, 4, 5, 6}, "direct", "test", true, nil)
	}()
	wait := func() {
		t.Helper()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("slot was not dispatched")
		}
	}
	for i := 0; i < 3; i++ {
		wait()
	}
	select {
	case <-entered:
		t.Fatal("more than three requests in flight")
	case <-time.After(30 * time.Millisecond):
	}
	select {
	case release <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("no active request")
	}
	wait() // replacement starts immediately rather than waiting on another slot.
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("canceled dispatch did not stop")
	}
	select {
	case <-entered:
		t.Fatal("a request was started after cancellation")
	default:
	}
	snap := svc.current()
	if snap.Live == nil || snap.Live.Success != 1 || snap.Live.Completed != 4 || snap.Live.RPS <= 0 {
		t.Fatalf("unlimited samples not recorded: %+v", snap.Live)
	}
}

func TestFixedPacingStillApplies(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Profile-Source", "direct")
		w.Header().Set("X-DB-Queries", "1")
		_, _ = w.Write([]byte("{}"))
	}))
	defer target.Close()
	svc, err := New(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	svc.phase("direct")
	settings, err := (Settings{RateMode: rateFixed, RPS: 20, Concurrency: 4}).defaults()
	if err != nil {
		t.Fatal(err)
	}
	samples, elapsed := svc.play(ctx, settings, []int{1, 2, 3, 4}, "direct", "fixed", true, nil)
	if elapsed < 150*time.Millisecond {
		t.Fatalf("dispatch did not respect global cadence: %v", elapsed)
	}
	for _, item := range samples {
		if item.err != nil {
			t.Fatal(item.err)
		}
	}
	if snap := svc.current(); snap.Live == nil || snap.Live.Success != 4 {
		t.Fatalf("fixed live snapshot: %+v", snap)
	}
}

func TestUnlimitedFullComparison(t *testing.T) {
	f := &fakeProfiles{cache: map[string]bool{}}
	target := httptest.NewServer(f)
	defer target.Close()
	svc, err := New(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(`{"requests":100,"concurrency":4,"rate_mode":"unlimited"}`))
	w := httptest.NewRecorder()
	svc.Handler(ctx).ServeHTTP(w, req)
	if w.Code != 202 {
		t.Fatalf("start: %d %s", w.Code, w.Body)
	}
	svc.Wait()
	result := svc.current()
	if result.State != "done" || len(result.Results) != 3 || result.Settings.RateMode != rateUnlimited || result.Settings.RPS != 0 || result.Completed != result.Total {
		t.Fatalf("unexpected run: %+v", result)
	}
	for _, r := range result.Results {
		if r.Success != 100 || r.Errors != 0 || r.RPS <= 0 || r.DBSelects != r.PGSelects {
			t.Fatalf("invalid result: %+v", r)
		}
	}
	if result.Results[0].DBSelects != 100 || result.Results[1].Misses < 1 || result.Results[2].Hits != 100 || result.Results[2].DBSelects != 0 {
		t.Fatalf("wrong comparison: %+v", result.Results)
	}
}

func TestAccessPatternsAndTraceFingerprint(t *testing.T) {
	settings := Settings{Requests: 5000, Seed: 42, AccessPattern: patternHot}
	defaultIDs := trace(Settings{Requests: 5000, Seed: 42})
	if !slices.Equal(defaultIDs, trace(settings)) {
		t.Fatal("hot trace compatibility changed")
	}
	for _, pattern := range []AccessPattern{patternHot, patternUniform, patternDistinct} {
		t.Run(string(pattern), func(t *testing.T) {
			settings.AccessPattern = pattern
			ids := trace(settings)
			warmIDs := unique(ids)
			plan := workloadPlan(pattern, ids, warmIDs)
			if plan.TraceVersion != traceVersion || len(plan.TraceSHA256) != 64 || plan.Requests != 5000 || plan.RepeatRequests+plan.UniqueProfiles != 5000 || !slices.Equal(ids, trace(settings)) {
				t.Fatalf("invalid trace plan %+v", plan)
			}
			for _, id := range ids {
				if id < firstBenchmarkProfile || id > lastBenchmarkProfile {
					t.Fatalf("invalid ID %d", id)
				}
			}
			if pattern == patternDistinct && plan.RepeatRequests != 0 {
				t.Fatal("distinct pattern repeated IDs")
			}
			if pattern == patternUniform && (plan.HotRequests < 15 || plan.HotRequests > 90) {
				t.Fatalf("uniform draws biased to hot set: %+v", plan)
			}
			if pattern == patternHot && (plan.HotRequests < 3750 || plan.HotRequests > 4250) {
				t.Fatalf("hot draws changed: %+v", plan)
			}
			if workloadPlan(pattern, trace(settings), warmIDs).TraceSHA256 != plan.TraceSHA256 {
				t.Fatal("fingerprint changed on same sequence")
			}
			changed := settings
			changed.Seed++
			if workloadPlan(pattern, trace(changed), unique(trace(changed))).TraceSHA256 == plan.TraceSHA256 {
				t.Fatal("different trace was not detected")
			}
		})
	}
}

func TestDistinctProfileWorkloadReusesExactTraceAcrossPhases(t *testing.T) {
	profiles := &fakeProfiles{cache: map[string]bool{}}
	target := httptest.NewServer(profiles)
	t.Cleanup(target.Close)
	svc, err := New(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := (Settings{Requests: 100, Seed: 43, AccessPattern: patternDistinct, RateMode: rateUnlimited}).defaults()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, ok := svc.start(ctx, settings); !ok {
		t.Fatal("not started")
	}
	svc.Wait()
	run := svc.current()
	if run.State != "done" || run.Completed != 400 || run.Total != 400 || run.WorkloadPlan == nil || run.WorkloadPlan.UniqueProfiles != 100 || run.WorkloadPlan.RepeatRequests != 0 {
		t.Fatalf("invalid plan: %+v", run)
	}
	if len(run.Results) != 3 || run.Results[0].DBSelects != 100 || run.Results[1].DBSelects != 100 || run.Results[1].Hits != 0 || run.Results[2].DBSelects != 0 || run.Results[2].Hits != 100 {
		t.Fatalf("different profile sequence: %+v", run.Results)
	}
	archive, ok := svc.archivedRun(run.ID)
	if !ok || archive.WorkloadPlan == nil || *archive.WorkloadPlan != *run.WorkloadPlan {
		t.Fatal("workload plan missing from archive")
	}
}

func TestProfileRunRecordsPGWorkOnlyAtPhaseBoundaries(t *testing.T) {
	profiles := &fakeProfiles{cache: map[string]bool{}, includePGWork: true}
	run := sampleRun(t, profiles)
	if run.State != "done" || len(run.Results) != 3 {
		t.Fatalf("unexpected run: %+v", run)
	}
	for _, phase := range run.Results {
		work := phase.PGWork
		if work == nil || phase.PGWorkIssue != "" || work.ExecutionMS != float64(phase.PGSelects)*.5 || work.SharedHits != phase.PGSelects*4 || work.SharedReads != phase.PGSelects || work.Rows != phase.PGSelects {
			t.Fatalf("wrong phase work: %+v %+v", phase, work)
		}
	}
	if *run.Results[2].PGWork != (PGWork{}) {
		t.Fatal("warm no-SELECT work must be measured zero")
	}
}

func TestKnownPostgreSQLStatsResetInvalidatesOtherwiseMatchingCounts(t *testing.T) {
	// All three HTTP phases and application/PG counts still agree; only the
	// reported statistics epoch changes during the final zero-SELECT phase.
	run := sampleRun(t, &fakeProfiles{cache: map[string]bool{}, includePGWork: true, resetPGWorkAt: 6})
	if run.State != "error" || len(run.Results) != 3 || !strings.Contains(run.Error, "reset_or_eviction") {
		t.Fatalf("reset must invalidate measurement: %+v", run)
	}
	warm := run.Results[2]
	if warm.Success != 100 || warm.DBSelects != 0 || warm.PGSelects != 0 || warm.PGWork != nil || warm.PGWorkIssue != "reset_or_eviction" {
		t.Fatalf("absolute measurements not preserved: %+v", warm)
	}
}

func TestFixedMaxRPS(t *testing.T) {
	s, err := (Settings{RPS: 10000}).defaults()
	if err != nil || s.RPS != 10000 || s.RateMode != rateFixed {
		t.Fatalf("fixed max: %+v %v", s, err)
	}
}
