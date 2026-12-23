package loadbenchmark

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Settings specifies a bounded, reproducible read workload.
type Settings struct {
	Requests    int    `json:"requests"`
	Concurrency int    `json:"concurrency"`
	RPS         int    `json:"rps"`
	Seed        int64  `json:"seed"`
	View        string `json:"view"`
}

func (s Settings) defaults() (Settings, error) {
	if s.Requests == 0 {
		s.Requests = 1000
	}
	if s.Concurrency == 0 {
		s.Concurrency = 8
	}
	if s.RPS == 0 {
		s.RPS = 200
	}
	if s.Seed == 0 {
		s.Seed = 42
	}
	if s.View == "" {
		s.View = "basic"
	}
	if s.View != "basic" && s.View != "overview" {
		return Settings{}, errors.New("view must be basic or overview")
	}
	if s.Requests < 100 || s.Requests > 5000 || s.Concurrency < 1 || s.Concurrency > 32 || s.RPS < 20 || s.RPS > 500 {
		return Settings{}, errors.New("requests must be 100–5000, concurrency 1–32, rps 20–500")
	}
	return s, nil
}

func trace(s Settings) []int {
	r := mathrand.New(mathrand.NewPCG(uint64(s.Seed), 0x9e3779b97f4a7c15))
	ids := make([]int, s.Requests)
	for i := range ids {
		if r.IntN(10) < 8 {
			ids[i] = 2 + r.IntN(100)
		} else {
			ids[i] = 102 + r.IntN(9899)
		}
	}
	return ids
}

func unique(ids []int) []int {
	seen := make(map[int]bool)
	out := make([]int, 0, len(ids))
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// Result is an observed phase. Percentiles use successful full HTTP responses.
type Result struct {
	Mode       string  `json:"mode"`
	Requests   int     `json:"requests"`
	Success    int     `json:"success"`
	Errors     int     `json:"errors"`
	DurationMS float64 `json:"duration_ms"`
	RPS        float64 `json:"rps"`
	P50MS      float64 `json:"p50_ms"`
	P95MS      float64 `json:"p95_ms"`
	P99MS      float64 `json:"p99_ms"`
	DBSelects  int64   `json:"db_selects"`
	PGSelects  int64   `json:"pg_selects"`
	Hits       int     `json:"hits"`
	Misses     int     `json:"misses"`
	HitRate    float64 `json:"hit_rate"`
}

// Run is the published snapshot of the current or most recent experiment.
type Run struct {
	State     string   `json:"state"`
	Phase     string   `json:"phase"`
	Completed int      `json:"completed"`
	Total     int      `json:"total"`
	Settings  Settings `json:"settings"`
	Results   []Result `json:"results"`
	Error     string   `json:"error,omitempty"`
}

type stats struct {
	AppSelects *int64 `json:"app_selects"`
	PGSelects  *int64 `json:"pg_selects"`
}

type sample struct {
	elapsed time.Duration
	hash    [sha256.Size]byte
	source  string
	selects int64
	err     error
}

// Service owns the run lifecycle and only accesses the profile service over HTTP.
type Service struct {
	base   string
	client *http.Client
	mu     sync.Mutex
	run    Run
	done   chan struct{}
}

// New constructs a service with a fixed, internal HTTP destination.
func New(base string) (*Service, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid PROFILE_URL")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 32
	transport.MaxConnsPerHost = 32
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Service{base: strings.TrimRight(base, "/"), client: client, run: Run{State: "idle", Results: []Result{}}}, nil
}

func (s *Service) current() Run {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.run
	out.Results = append([]Result{}, out.Results...)
	return out
}

func (s *Service) phase(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.run.Phase = name
}

func (s *Service) progress() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.run.Completed++
}

func (s *Service) finish(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.run.State = "error"
		s.run.Error = err.Error()
	} else {
		s.run.State = "done"
		s.run.Phase = "done"
	}
	close(s.done)
}

func (s *Service) start(ctx context.Context, settings Settings) (Run, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.run.State == "running" {
		return s.run, false
	}
	ids := trace(settings)
	warmIDs := unique(ids)
	var nonce [16]byte
	rand.Read(nonce[:])
	namespace := "bench-" + hex.EncodeToString(nonce[:])
	s.run = Run{State: "running", Phase: "warming_db", Total: len(warmIDs) + 3*len(ids), Settings: settings, Results: []Result{}}
	s.done = make(chan struct{})
	go func() {
		runCtx, cancel := context.WithTimeout(ctx, 18*time.Minute)
		defer cancel()
		s.finish(s.execute(runCtx, settings, ids, warmIDs, namespace))
	}()
	return s.run, true
}

// Wait blocks until the active run finishes after its owning context is canceled.
func (s *Service) Wait() {
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done != nil {
		<-done
	}
	s.client.CloseIdleConnections()
}

func (s *Service) request(ctx context.Context, mode, namespace, view string, id int) sample {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.base+"/profiles/"+strconv.Itoa(id)+"?mode="+mode+"&namespace="+namespace+"&view="+view, nil)
	if err != nil {
		return sample{err: fmt.Errorf("build profile request: %w", err)}
	}
	started := time.Now()
	resp, err := s.client.Do(req)
	if err != nil {
		return sample{err: fmt.Errorf("profile HTTP: %w", err)}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024+1))
	elapsed := time.Since(started)
	if err != nil || len(data) > 64*1024 || len(data) == 0 || resp.StatusCode != http.StatusOK {
		return sample{err: fmt.Errorf("profile response HTTP %d: unreadable, oversized or unsuccessful", resp.StatusCode)}
	}
	source := resp.Header.Get("X-Profile-Source")
	selects, err := strconv.ParseInt(resp.Header.Get("X-DB-Queries"), 10, 64)
	validSource := (mode == "direct" && source == "direct" && selects == 1) || (mode == "cache" && ((source == "hit" && selects == 0) || (source == "miss" && selects >= 1 && selects <= 10)))
	if err != nil || !validSource {
		return sample{err: errors.New("invalid profile metrics headers")}
	}
	return sample{elapsed: elapsed, hash: sha256.Sum256(data), source: source, selects: selects}
}

func (s *Service) stats(ctx context.Context) (stats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.base+"/stats", nil)
	if err != nil {
		return stats{}, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return stats{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return stats{}, fmt.Errorf("profile stats HTTP %d", res.StatusCode)
	}
	var v stats
	if err := json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&v); err != nil {
		return stats{}, err
	}
	if v.AppSelects == nil || v.PGSelects == nil || *v.AppSelects < 0 || *v.PGSelects < 0 {
		return stats{}, errors.New("missing or invalid SQL counters")
	}
	return v, nil
}

func (s *Service) play(ctx context.Context, settings Settings, ids []int, mode, namespace string, paced bool) ([]sample, time.Duration) {
	// Dispatch in trace order, with bounded in-flight concurrency. When overloaded
	// the global dispatch rate drops instead of accumulating an unbounded queue.
	out := make([]sample, len(ids))
	sem := make(chan struct{}, settings.Concurrency)
	var wg sync.WaitGroup
	interval := time.Second / time.Duration(settings.RPS)
	began := time.Now()
	next := began
loop:
	for i, id := range ids {
		if paced {
			if delay := time.Until(next); delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					break loop
				case <-timer.C:
				}
			}
		}
		select {
		case <-ctx.Done():
			break loop
		case sem <- struct{}{}:
		}
		next = time.Now().Add(interval)
		wg.Go(func() {
			defer func() { <-sem }()
			out[i] = s.request(ctx, mode, namespace, settings.View, id)
			s.progress()
		})
	}
	wg.Wait()
	return out, time.Since(began)
}

func percentile(values []float64, percent int) float64 {
	if len(values) == 0 {
		return 0
	}
	return values[(len(values)*percent+99)/100-1]
}

func (s *Service) execute(ctx context.Context, settings Settings, ids, warmIDs []int, namespace string) error {
	warm, _ := s.play(ctx, settings, warmIDs, "direct", namespace, false)
	for _, item := range warm {
		if item.err != nil {
			return fmt.Errorf("database warmup: %w", item.err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	reference := make(map[int][sha256.Size]byte)
	for _, phase := range []string{"direct", "cold", "warm"} {
		s.phase(phase)
		before, err := s.stats(ctx)
		if err != nil {
			return fmt.Errorf("%s before: %w", phase, err)
		}
		mode := "cache"
		if phase == "direct" {
			mode = "direct"
		}
		samples, elapsed := s.play(ctx, settings, ids, mode, namespace, true)
		if err := ctx.Err(); err != nil {
			return err
		}
		after, err := s.stats(ctx)
		if err != nil {
			return fmt.Errorf("%s after: %w", phase, err)
		}
		result := Result{Mode: phase, Requests: len(ids), DurationMS: float64(elapsed) / float64(time.Millisecond), DBSelects: *after.AppSelects - *before.AppSelects, PGSelects: *after.PGSelects - *before.PGSelects}
		var values []float64
		var headerSelects int64
		var firstError error
		for i, item := range samples {
			if item.err != nil {
				result.Errors++
				if firstError == nil {
					firstError = item.err
				}
				continue
			}
			headerSelects += item.selects
			if phase == "direct" {
				if _, ok := reference[ids[i]]; !ok {
					reference[ids[i]] = item.hash
				}
			}
			if hash, ok := reference[ids[i]]; !ok || hash != item.hash {
				result.Errors++
				if firstError == nil {
					firstError = errors.New("profile response differs from direct baseline")
				}
				continue
			}
			result.Success++
			if item.source == "hit" {
				result.Hits++
			}
			if item.source == "miss" {
				result.Misses++
			}
			values = append(values, float64(item.elapsed)/float64(time.Millisecond))
		}
		sort.Float64s(values)
		result.P50MS = percentile(values, 50)
		result.P95MS = percentile(values, 95)
		result.P99MS = percentile(values, 99)
		result.RPS = float64(len(ids)) / elapsed.Seconds()
		if result.Hits+result.Misses > 0 {
			result.HitRate = float64(result.Hits) / float64(result.Hits+result.Misses)
		}
		s.mu.Lock()
		s.run.Results = append(s.run.Results, result)
		s.mu.Unlock()
		if result.Errors > 0 {
			return fmt.Errorf("%s: %d unsuccessful responses: %w", phase, result.Errors, firstError)
		}
		if result.DBSelects != headerSelects || result.PGSelects != headerSelects {
			return fmt.Errorf("%s: SQL counters disagree (HTTP=%d app=%d PostgreSQL=%d); another request or counter reset may have contaminated the run", phase, headerSelects, result.DBSelects, result.PGSelects)
		}
	}
	return nil
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// Handler exposes run control, progress and liveness. root owns background work.
func (s *Service) Handler(root context.Context) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /runs/current", func(w http.ResponseWriter, _ *http.Request) { reply(w, 200, s.current()) })
	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		var settings Settings
		if err := decoder.Decode(&settings); err != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
			reply(w, 400, map[string]string{"error": "invalid settings JSON"})
			return
		}
		settings, err := settings.defaults()
		if err != nil {
			reply(w, 400, map[string]string{"error": err.Error()})
			return
		}
		run, started := s.start(root, settings)
		if !started {
			reply(w, 409, map[string]string{"error": "benchmark already running"})
			return
		}
		reply(w, 202, run)
	})
	return mux
}
