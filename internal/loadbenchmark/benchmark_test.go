package loadbenchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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
	for _, settings := range []Settings{{Requests: 99}, {Requests: 5001}, {Concurrency: 33}, {Concurrency: -1}, {RPS: 19}, {RPS: 501}, {View: "invalid"}} {
		if _, err := settings.defaults(); err == nil {
			t.Errorf("accepted %+v", settings)
		}
	}
	defaults, err := (Settings{}).defaults()
	if err != nil || defaults != (Settings{Requests: 1000, Concurrency: 8, RPS: 200, Seed: 42, View: "basic"}) {
		t.Fatalf("defaults: %+v %v", defaults, err)
	}
}

type fakeProfiles struct {
	mu           sync.Mutex
	cache        map[string]bool
	selects      int
	wrongData    bool
	wrongCounter bool
	wantView     string
}

func (f *fakeProfiles) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/stats" {
		pg := f.selects
		if f.wrongCounter {
			pg = f.selects * 2
		}
		_ = json.NewEncoder(w).Encode(map[string]int{"app_selects": f.selects, "pg_selects": pg})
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
	r := first.Results
	if r[0].DBSelects != 100 || r[0].PGSelects != 100 || r[1].Misses < 1 || r[1].Misses >= 100 || r[2].Hits != 100 || r[2].DBSelects != 0 || r[2].PGSelects != 0 {
		t.Fatalf("wrong comparison %+v", r)
	}
	for _, v := range r {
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
