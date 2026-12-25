package profiledemo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

type fakeRepo struct {
	city  string
	reads int64
}

func (r *fakeRepo) read(_ context.Context, id int, v view) ([]byte, error) {
	r.reads++
	if v == overviewView {
		return []byte(fmt.Sprintf(`{"id":%d,"city":%q,"connections":[]}`, id, r.city)), nil
	}
	return []byte(fmt.Sprintf(`{"id":%d,"city":%q}`, id, r.city)), nil
}
func (r *fakeRepo) update(_ context.Context, city string, expected *string) error {
	if expected != nil && r.city != *expected {
		return errCityChanged
	}
	r.city = city
	return nil
}
func (r *fakeRepo) stats(context.Context) (databaseStats, error) {
	return databaseStats{Calls: r.reads, Work: postgresWork{ExecutionMS: float64(r.reads) * 0.75, SharedHits: r.reads * 3, Rows: r.reads, StatsReset: "test-epoch"}}, nil
}
func (r *fakeRepo) ready(context.Context) error { return nil }

type fakeCache struct {
	values       map[string][]byte
	rejectDelete bool
	rejectGet    bool
	conflict     bool
	conditional  bool
}

func (f *fakeCache) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	if f.rejectGet {
		return nil, fmt.Errorf("offline")
	}
	if data, ok := f.values[r.Key]; ok {
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Data: data}, nil
	}
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
}
func (f *fakeCache) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	f.conditional = r.ExpectedRev != nil && *r.ExpectedRev == 0
	f.values[r.Key] = r.Data
	if f.conflict {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT}, nil
	}
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
}
func (f *fakeCache) Delete(_ context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	if f.rejectDelete {
		return nil, fmt.Errorf("offline")
	}
	delete(f.values, r.Key)
	return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_DELETED}, nil
}
func TestProfileReadPaths(t *testing.T) {
	repo := &fakeRepo{city: "Paris"}
	cache := &fakeCache{values: map[string][]byte{}}
	h := (&service{repo: repo, cache: cache}).handler()
	run := func(path, source, queries string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != 200 || w.Header().Get("X-Profile-Source") != source || w.Header().Get("X-DB-Queries") != queries {
			t.Fatalf("path %s: %d %v %s", path, w.Code, w.Result().Header, w.Body.String())
		}
		return w
	}
	direct := run("/profiles/1?mode=direct", "direct", "1")
	if direct.Header().Get("X-Profile-Cache-Key") != "" {
		t.Fatal("direct request did not use a cache key")
	}
	baseline := direct.Body.String()
	miss := run("/profiles/1?mode=cache", "miss", "1")
	if miss.Body.String() != baseline || !cache.conditional || miss.Header().Get("X-Profile-Cache-Key") != "profile-demo:manual:1" {
		t.Fatalf("cache fill must identify its manual key and conditionally insert: %s", miss.Body.String())
	}
	if hit := run("/profiles/1?mode=cache", "hit", "0").Body.String(); hit != baseline {
		t.Fatal("cache hit mismatch")
	}
	if w := run("/profiles/2?mode=cache&namespace=run-a", "miss", "1"); w.Header().Get("X-Profile-Cache-Key") != "" {
		t.Fatal("benchmark namespaces must not be exposed")
	}
	run("/profiles/2?mode=cache&namespace=run-b", "miss", "1")
	cache.conflict = true
	run("/profiles/3?mode=cache&namespace=run-b", "miss", "1")
	if w := run("/profiles/3?mode=cache&namespace=run-b", "hit", "0"); !json.Valid(w.Body.Bytes()) {
		t.Fatal("invalid value")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/stats", nil))
	var stats struct {
		App  int64        `json:"app_selects"`
		PG   int64        `json:"pg_selects"`
		Work postgresWork `json:"pg_work"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &stats); err != nil || stats.App != 5 || stats.PG != 5 || stats.Work.ExecutionMS != 3.75 || stats.Work.SharedHits != 15 || stats.Work.Rows != 5 || stats.Work.StatsReset != "test-epoch" {
		t.Fatalf("stats %s", w.Body)
	}
	cache.rejectGet = true
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/profiles/1?mode=cache", nil))
	if w.Code != 503 || repo.reads != 5 {
		t.Fatal("unavailable cache must not mask fallback as success")
	}
}
func TestManualUpdate(t *testing.T) {
	repo := &fakeRepo{city: "Paris"}
	cache := &fakeCache{values: map[string][]byte{}}
	h := (&service{repo: repo, cache: cache}).handler()
	get := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/profiles/1?mode=cache", nil))
		return w
	}
	update := func(city string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/profiles/1", strings.NewReader(fmt.Sprintf(`{"city":%q}`, city))))
		return w
	}
	get()
	cache.rejectDelete = true
	if w := update("Berlin"); w.Code != 503 || repo.city != "Paris" {
		t.Fatalf("unsafe update: %s", w.Body)
	}
	cache.rejectDelete = false
	if w := update("Berlin"); w.Code != 200 {
		t.Fatalf("update failed: %s", w.Body)
	}
	fresh := get()
	if fresh.Header().Get("X-Profile-Source") != "miss" || !strings.Contains(fresh.Body.String(), "Berlin") {
		t.Fatal("old profile returned")
	}
	if w := get(); w.Header().Get("X-Profile-Source") != "hit" || !strings.Contains(w.Body.String(), "Berlin") {
		t.Fatal("new profile not cached")
	}
}

func TestOverviewNamespaceAndManualInvalidation(t *testing.T) {
	repo := &fakeRepo{city: "Paris"}
	cache := &fakeCache{values: map[string][]byte{}}
	h := (&service{repo: repo, cache: cache}).handler()
	get := func(q string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/profiles/1?mode=cache"+q, nil))
		return w
	}
	basic := get("")
	overview := get("&view=overview")
	if basic.Header().Get("X-Profile-Cache-Key") != "profile-demo:manual:1" || overview.Header().Get("X-Profile-Cache-Key") != "profile-demo:manual:overview:1" {
		t.Fatal("manual keys must correspond to the actual profile view")
	}
	if basic.Header().Get("X-Profile-Source") != "miss" || overview.Header().Get("X-Profile-Source") != "miss" || !strings.Contains(overview.Body.String(), "connections") || strings.Contains(basic.Body.String(), "connections") {
		t.Fatal("view collision")
	}
	if get("").Header().Get("X-Profile-Source") != "hit" || get("&view=overview").Header().Get("X-Profile-Source") != "hit" {
		t.Fatal("both views should be cached")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/profiles/1", strings.NewReader(`{"city":"Rome"}`)))
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	for _, q := range []string{"", "&view=overview"} {
		result := get(q)
		if result.Header().Get("X-Profile-Source") != "miss" || !strings.Contains(result.Body.String(), "Rome") {
			t.Fatalf("stale %s: %s", q, result.Body.String())
		}
	}
	if get("&view=invalid").Code != 400 {
		t.Fatal("unknown view accepted")
	}
}
