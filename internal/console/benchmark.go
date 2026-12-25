package console

import (
	"encoding/hex"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// Only the explicitly configured internal services are reachable. The Console
// is not on the measured request path. Serialize starts and manual requests
// so a sample profile read/write cannot pollute the benchmark's SQL counters.
func (s *Server) benchmark(w http.ResponseWriter, r *http.Request) {
	if s.cfg.BenchmarkURL == "" || s.cfg.ProfilesURL == "" {
		fail(w, http.StatusServiceUnavailable, "Cache benchmark is not configured")
		return
	}
	endpoint := strings.TrimRight(s.cfg.BenchmarkURL, "/")
	switch {
	case r.URL.Path == "/api/v1/benchmark/topology":
		endpoint += "/topology"
	case r.URL.Path == "/api/v1/benchmark/runs/current":
		endpoint += "/runs/current"
	case r.URL.Path == "/api/v1/benchmark/runs/history":
		endpoint += "/runs/history"
	case r.URL.Path == "/api/v1/benchmark/runs/history/status":
		endpoint += "/runs/history/status"
	case strings.HasPrefix(r.URL.Path, "/api/v1/benchmark/runs/"):
		id := r.PathValue("id")
		if _, err := hex.DecodeString(id); len(id) != 32 || err != nil {
			fail(w, http.StatusBadRequest, "Invalid benchmark run ID")
			return
		}
		endpoint += "/runs/" + id
		if r.Method == http.MethodPost {
			endpoint += "/cancel"
		}
	case r.URL.Path == "/api/v1/benchmark/runs":
		s.benchmarkMu.Lock()
		defer s.benchmarkMu.Unlock()
		endpoint += "/runs"
	default:
		freshness := r.URL.Path == "/api/v1/benchmark/profile-freshness"
		id, err := strconv.Atoi(r.PathValue("id"))
		if freshness {
			id, err = 1, nil
		}
		if err != nil || id < 1 || id > 10000 || (r.Method == http.MethodPost && id != 1) {
			fail(w, http.StatusBadRequest, "Invalid demo profile ID")
			return
		}
		mode := r.URL.Query().Get("mode")
		view := r.URL.Query().Get("view")
		if view == "" {
			view = "basic"
		}
		if view != "basic" && view != "overview" {
			fail(w, http.StatusBadRequest, "View must be basic or overview")
			return
		}
		if r.Method == http.MethodGet && mode != "direct" && mode != "cache" {
			fail(w, http.StatusBadRequest, "Mode must be direct or cache")
			return
		}
		s.benchmarkMu.Lock()
		defer s.benchmarkMu.Unlock()
		var run struct {
			State string `json:"state"`
		}
		if err := s.fetch(r.Context(), endpoint+"/runs/current", &run); err != nil {
			fail(w, http.StatusBadGateway, "Benchmark service unavailable")
			return
		}
		if run.State == "running" {
			fail(w, http.StatusConflict, "Wait until the benchmark finishes")
			return
		}
		endpoint = strings.TrimRight(s.cfg.ProfilesURL, "/") + "/profiles/" + strconv.Itoa(id)
		if freshness {
			endpoint += "/freshness"
		} else if r.Method == http.MethodGet {
			endpoint += "?mode=" + mode + "&namespace=manual&view=" + view
		}
	}
	if r.Method == http.MethodPost && !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		fail(w, http.StatusUnsupportedMediaType, "Expected application/json")
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, endpoint, r.Body)
	if err != nil {
		fail(w, http.StatusBadGateway, "Invalid benchmark service endpoint")
		return
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	res, err := s.http.Do(req)
	if err != nil {
		fail(w, http.StatusBadGateway, "Benchmark service unavailable")
		return
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	if err != nil || len(body) > maxBody {
		fail(w, http.StatusBadGateway, "Invalid benchmark service response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	for _, name := range []string{"X-Profile-Source", "X-DB-Queries", "X-Profile-Cache-Key"} {
		if value := res.Header.Get(name); value != "" {
			w.Header().Set(name, value)
		}
	}
	w.WriteHeader(res.StatusCode)
	_, _ = w.Write(body)
}
