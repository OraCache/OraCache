package profiledemo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

type fakePulseRepo struct {
	fakeRepo
	cities map[int]string
	writes int64
}

func (f *fakePulseRepo) preparePulse(context.Context) error {
	f.cities = map[int]string{}
	return nil
}
func (f *fakePulseRepo) pulseUpdate(_ context.Context, id int, city string) error {
	f.cities[id] = city
	f.writes++
	return nil
}
func (f *fakePulseRepo) pulseWrites(context.Context) (int64, error) {
	return f.writes, nil
}
func (f *fakePulseRepo) read(ctx context.Context, id int, v view) ([]byte, error) {
	if pulseMeter(ctx) == nil {
		return f.fakeRepo.read(ctx, id, v)
	}
	f.reads++
	city := f.cities[id]
	if city == "" {
		city = "Paris"
	}
	if v == overviewView {
		return []byte(fmt.Sprintf(`{"id":%d,"city":%q,"connections":[]}`, id, city)), nil
	}
	return []byte(fmt.Sprintf(`{"id":%d,"city":%q}`, id, city)), nil
}

func TestPulseProfileCountersAndNamespaceIsolation(t *testing.T) {
	repo := &fakePulseRepo{fakeRepo: fakeRepo{city: "Paris"}}
	cache := &fakeCache{values: map[string][]byte{}}
	h := (&service{repo: repo, cache: cache}).handler()
	ns := "bench-00000000000000000000000000000001-cold"
	next := "bench-00000000000000000000000000000001-warm"
	call := func(method, path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != want {
			t.Fatalf("%s %s: got HTTP %d want %d: %s", method, path, w.Code, want, w.Body)
		}
		return w
	}
	getPath := func(namespace, mode string) string {
		return "/pulse/profiles/2?namespace=" + namespace + "&mode=" + mode + "&view=basic"
	}
	require := func(w *httptest.ResponseRecorder, source string, counts pulseCounts, city string) {
		t.Helper()
		if w.Header().Get("X-Profile-Source") != source || !strings.Contains(w.Body.String(), strconv.Quote(city)) {
			t.Fatalf("expected source %s city %s, got %v %s", source, city, w.Header(), w.Body)
		}
		for k, n := range map[string]int{"Select": counts.Select, "Update": counts.Update, "Get": counts.Get, "Fill": counts.Fill, "Invalidate": counts.Invalidate} {
			if got := w.Header().Get("X-Pulse-" + k); got != strconv.Itoa(n) {
				t.Fatalf("%s %s: got %q want %d", source, k, got, n)
			}
		}
	}
	call(http.MethodPost, "/pulse/prepare?namespace="+ns+"&view=basic", 200)
	direct := getPath(ns, "direct")
	cached := getPath(ns, "cache")
	require(call(http.MethodGet, direct, 200), "direct", pulseCounts{Select: 1}, "Paris")
	require(call(http.MethodGet, cached, 200), "miss", pulseCounts{Select: 1, Get: 2, Fill: 1}, "Paris")
	require(call(http.MethodGet, cached, 200), "hit", pulseCounts{Get: 1}, "Paris")

	cache.rejectDelete = true
	call(http.MethodPut, cached, 503)
	if repo.writes != 0 {
		t.Fatal("DB must not mutate if invalidation fails")
	}
	cache.rejectDelete = false
	require(call(http.MethodPut, cached, 200), "write", pulseCounts{Update: 1, Invalidate: 1}, "Pulse 2")
	require(call(http.MethodGet, direct, 200), "direct", pulseCounts{Select: 1}, "Pulse 2")
	require(call(http.MethodGet, cached, 200), "miss", pulseCounts{Select: 1, Get: 2, Fill: 1}, "Pulse 2")
	require(call(http.MethodGet, cached, 200), "hit", pulseCounts{Get: 1}, "Pulse 2")
	if repo.writes != 1 {
		t.Fatalf("one successful update expected, got %d", repo.writes)
	}
	// The phase seed is freshly restored; old cache entries are inaccessible.
	call(http.MethodPost, "/pulse/prepare?namespace="+next+"&view=basic", 200)
	call(http.MethodGet, cached, 409)
	require(call(http.MethodGet, getPath(next, "cache"), 200), "miss", pulseCounts{Select: 1, Get: 2, Fill: 1}, "Paris")
	require(call(http.MethodPut, getPath(next, "direct"), 200), "write", pulseCounts{Update: 1}, "Pulse 2")
	if repo.fakeRepo.city != "Paris" || repo.writes != 2 || repo.reads != 5 {
		t.Fatalf("pulse state must not mutate the manual profile; writes/read=%d/%d, city=%s", repo.writes, repo.reads, repo.fakeRepo.city)
	}
	if w := call(http.MethodGet, "/profiles/1?mode=direct", 200); !strings.Contains(w.Body.String(), "Paris") {
		t.Fatal("manual profile was affected by benchmark writes")
	}
	call(http.MethodPost, "/pulse/prepare?namespace=manual&view=basic", 400)
	call(http.MethodGet, "/pulse/profiles/1?namespace="+next+"&mode=cache&view=basic", 400)
}

func TestPulseLedgerDrainsCancelledRequestsAndSealsNamespace(t *testing.T) {
	repo := &fakePulseRepo{fakeRepo: fakeRepo{city: "Paris"}}
	svc := &service{repo: repo, cache: &fakeCache{values: map[string][]byte{}}}
	h := svc.handler()
	ns := "bench-00000000000000000000000000000001-cold"
	prepare := httptest.NewRecorder()
	h.ServeHTTP(prepare, httptest.NewRequest(http.MethodPost, "/pulse/prepare?namespace="+ns+"&view=basic", nil))
	if prepare.Code != 200 {
		t.Fatal(prepare.Body.String())
	}
	// Hold stripe lock so the measured handler cannot reach DB. Cancellation
	// must release it while the stripe remains held and let drain complete.
	lock := svc.pulse.keys[2]
	if e := lock.Acquire(context.Background(), 256); e != nil {
		t.Fatal(e)
	}
	defer lock.Release(256)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	path := "/pulse/profiles/2?namespace=" + ns + "&view=basic&mode=direct&measured=1"
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx))
		result <- w
	}()
	deadline := time.Now().Add(time.Second)
	for {
		svc.pulse.ledger.mu.Lock()
		started := svc.pulse.ledger.StartedRead
		svc.pulse.ledger.mu.Unlock()
		if started == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("handler did not start")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case w := <-result:
		if w.Code != 503 {
			t.Fatalf("cancel status %d", w.Code)
		}
	case <-time.After(time.Second):
		t.Fatal("stripe wait did not respect cancellation")
	}
	drain := httptest.NewRecorder()
	h.ServeHTTP(drain, httptest.NewRequest(http.MethodPost, "/pulse/drain?namespace="+ns, nil))
	if drain.Code != 200 {
		t.Fatal(drain.Body.String())
	}
	var decoded map[string]any
	if e := json.Unmarshal(drain.Body.Bytes(), &decoded); e != nil {
		t.Fatal(e)
	}
	if decoded["started_read"] != float64(1) || decoded["completed_read"] != float64(1) || decoded["failed_read"] != float64(1) || decoded["select_attempts"] != float64(0) {
		t.Fatalf("wrong accounting %s", drain.Body.String())
	}
	var errorsEvidence struct {
		Version string                 `json:"dependency_error_version"`
		Errors  []PulseDependencyError `json:"dependency_errors"`
	}
	if e := json.Unmarshal(drain.Body.Bytes(), &errorsEvidence); e != nil {
		t.Fatal(e)
	}
	if errorsEvidence.Version != PulseDependencyErrorVersion || len(errorsEvidence.Errors) != 1 || errorsEvidence.Errors[0] != (PulseDependencyError{Operation: "read", Stage: stageStripeLock, Cause: causeCancelled, Count: 1}) {
		t.Fatalf("lock cancellation class absent: %s", drain.Body.String())
	}
	late := httptest.NewRecorder()
	h.ServeHTTP(late, httptest.NewRequest(http.MethodGet, path, nil))
	if late.Code != 409 {
		t.Fatalf("sealed phase accepted late request %d", late.Code)
	}
}
