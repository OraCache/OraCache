package console

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBenchmarkProxyBoundary(t *testing.T) {
	state := "idle"
	generator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/topology" {
			respond(w, 200, map[string]bool{"ready": true})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/runs/history/status" {
			respond(w, 200, map[string]any{"persistent": true, "saved_runs": 2})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/runs/history" {
			respond(w, 200, []map[string]string{{"id": strings.Repeat("a", 32), "state": "done"}})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/runs/"+strings.Repeat("a", 32) {
			respond(w, 200, map[string]string{"id": strings.Repeat("a", 32), "state": "done"})
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/runs/"+strings.Repeat("a", 32)+"/cancel" {
			respond(w, 202, map[string]bool{"cancel_requested": true})
			return
		}
		if r.URL.Path == "/runs/current" {
			respond(w, 200, map[string]string{"state": state})
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/runs" {
			state = "running"
			respond(w, 202, map[string]string{"state": state})
			return
		}
		t.Errorf("unexpected generator request %s", r.URL.Path)
		http.NotFound(w, r)
	}))
	defer generator.Close()
	count := 0
	profiles := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count++
		if r.Method == http.MethodPost && r.URL.Path == "/profiles/1/freshness" {
			respond(w, 200, map[string]string{"state": "verified", "mutation_state": "applied"})
			return
		}
		if r.URL.Path != "/profiles/1" || r.URL.Query().Get("namespace") != "manual" || r.URL.Query().Get("mode") != "cache" || r.URL.Query().Get("view") != "overview" || r.URL.Query().Has("other") {
			t.Errorf("unexpected profile request %s", r.URL.String())
		}
		w.Header().Set("X-Profile-Source", "hit")
		w.Header().Set("X-DB-Queries", "0")
		w.Header().Set("X-Profile-Cache-Key", "profile-demo:manual:overview:1")
		respond(w, 200, map[string]int{"id": 1})
	}))
	defer profiles.Close()
	s := &Server{cfg: Config{BenchmarkURL: generator.URL, ProfilesURL: profiles.URL}, http: generator.Client(), mutationSlots: make(chan struct{}, 4)}
	handler, err := s.Handler(Assets("."))
	if err != nil {
		t.Fatal(err)
	}
	invoke := func(method, path, body string, code int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "http://127.0.0.1:4080"+path, strings.NewReader(body))
		req.Header.Set("Origin", "http://127.0.0.1:4080")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != code {
			t.Fatalf("%s %s: %d want %d: %s", method, path, rec.Code, code, rec.Body.String())
		}
		return rec
	}
	rec := invoke(http.MethodGet, "/api/v1/benchmark/profiles/1?mode=cache&view=overview&namespace=evil&other=bad", "", 200)
	if rec.Header().Get("X-Profile-Source") != "hit" || rec.Header().Get("X-DB-Queries") != "0" || rec.Header().Get("X-Profile-Cache-Key") != "profile-demo:manual:overview:1" {
		t.Fatal("cache headers lost")
	}
	invoke(http.MethodGet, "/api/v1/benchmark/profiles/1?mode=bad", "", 400)
	invoke(http.MethodGet, "/api/v1/benchmark/profiles/1?mode=cache&view=invalid", "", 400)
	invoke(http.MethodPost, "/api/v1/benchmark/profiles/2", "{}", 400)
	invoke(http.MethodGet, "/api/v1/benchmark/topology", "", 200)
	invoke(http.MethodGet, "/api/v1/benchmark/runs/history", "", 200)
	invoke(http.MethodGet, "/api/v1/benchmark/runs/history/status", "", 200)
	invoke(http.MethodGet, "/api/v1/benchmark/runs/"+strings.Repeat("a", 32), "", 200)
	invoke(http.MethodGet, "/api/v1/benchmark/runs/bad", "", 400)
	invoke(http.MethodPost, "/api/v1/benchmark/runs/bad/cancel", "{}", 400)
	invoke(http.MethodPost, "/api/v1/benchmark/runs/"+strings.Repeat("a", 32)+"/cancel", "{}", 202)
	invoke(http.MethodPost, "/api/v1/benchmark/profile-freshness", `{"city":"B","expected_city":"A"}`, 200)
	invoke(http.MethodPost, "/api/v1/benchmark/runs", "{}", 202)
	invoke(http.MethodPost, "/api/v1/benchmark/profile-freshness", `{"city":"C","expected_city":"B"}`, 409)
	invoke(http.MethodGet, "/api/v1/benchmark/profiles/1?mode=cache", "", 409)
	if count != 2 {
		t.Fatalf("unexpected upstream profile requests %d", count)
	}
}
