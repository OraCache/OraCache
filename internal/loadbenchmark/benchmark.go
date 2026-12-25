package loadbenchmark

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	cp "github.com/OraCache/oracache/gen/controlplane/v1"
	"google.golang.org/grpc"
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

const (
	rateFixed             = "fixed"
	rateUnlimited         = "unlimited"
	firstBenchmarkProfile = 2 // profile 1 is reserved for manual inspection/invalidation
	lastBenchmarkProfile  = 10000
	hotPopulation         = 100
	traceVersion          = "pcg-profile-id-v1"
)

// AccessPattern defines how the deterministic sequence chooses profile IDs.
type AccessPattern string

const (
	patternHot      AccessPattern = "hot"
	patternUniform  AccessPattern = "uniform"
	patternDistinct AccessPattern = "distinct"
)

// Settings specifies a bounded, reproducible workload.
type Settings struct {
	ProfileCount  int             `json:"profile_count,omitempty"`
	Pulse         *PulseSettings  `json:"pulse,omitempty"`
	Scenario      string          `json:"scenario"`
	Requests      int             `json:"requests"`
	Concurrency   int             `json:"concurrency"`
	RPS           int             `json:"rps"`
	RateMode      string          `json:"rate_mode"`
	Seed          int64           `json:"seed"`
	View          string          `json:"view"`
	AccessPattern AccessPattern   `json:"access_pattern"`
	Network       Network         `json:"network"`
	Stress        *StressSettings `json:"stress,omitempty"`
}

func (s Settings) defaults() (Settings, error) {
	if s.Scenario == "" {
		s.Scenario = "read"
	}
	if s.Pulse != nil && (s.Scenario != "read" || s.Pulse.WriteRPS < 0 || s.Pulse.WriteRPS > 2000 || (s.RateMode == rateUnlimited && (s.Pulse.WriteRPS != 0 || s.Pulse.Auto || s.Pulse.DurationSec != 0))) {
		return Settings{}, errors.New("pulse requires HTTP mode and write RPS 0–2000; unlimited is read-only with explicit concurrency")
	}
	if s.Scenario == "stress" {
		return normalizeStress(s)
	}
	if s.Scenario != "read" && s.Scenario != "replication" {
		return Settings{}, errors.New("scenario must be read, replication or stress")
	}
	if s.Stress != nil {
		return Settings{}, errors.New("stress settings require stress scenario")
	}
	if s.Requests == 0 {
		if s.Scenario == "replication" {
			s.Requests = 10
		} else {
			s.Requests = 1000
		}
	}
	if s.Concurrency == 0 {
		s.Concurrency = 8
	}
	// Preserve legacy clients: an omitted mode (even with rps=0) uses the
	// same fixed-rate defaults as before. Unlimited is explicit.
	if s.RateMode == "" {
		s.RateMode = rateFixed
	}
	switch s.RateMode {
	case rateFixed:
		if s.Pulse != nil && !s.Pulse.saturated() && s.RPS == 0 && s.Pulse.WriteRPS == 0 {
			return Settings{}, errors.New("set a positive read or write target for fixed-rate mode")
		}
		if s.RPS == 0 && s.Pulse == nil {
			s.RPS = 200
		}
		if (s.Pulse == nil && s.RPS < 20) || s.RPS < 0 || s.RPS > 10000 {
			return Settings{}, errors.New("fixed rps must be 20–10000")
		}
	case rateUnlimited:
		if s.RPS != 0 {
			return Settings{}, errors.New("unlimited rate mode requires rps=0 or omitted")
		}
	default:
		return Settings{}, errors.New("rate_mode must be fixed or unlimited")
	}
	if s.Seed == 0 {
		s.Seed = 42
	}
	if !s.Network.valid() {
		return Settings{}, errors.New("network RTT must be 0..200 ms for each hop")
	}
	if s.View == "" {
		s.View = "basic"
	}
	if s.View != "basic" && s.View != "overview" {
		return Settings{}, errors.New("view must be basic or overview")
	}
	if s.AccessPattern == "" {
		s.AccessPattern = patternHot
	}
	switch s.AccessPattern {
	case patternHot, patternUniform, patternDistinct:
	default:
		return Settings{}, errors.New("access_pattern must be hot, uniform or distinct")
	}
	maxConcurrency := 32
	if s.Pulse != nil && s.Pulse.DurationSec > 0 {
		maxConcurrency = pulseMax
	}
	if s.Concurrency < 1 || s.Concurrency > maxConcurrency {
		return Settings{}, fmt.Errorf("concurrency must be 1–%d", maxConcurrency)
	}
	if s.Scenario == "replication" && (s.Requests < 1 || s.Requests > maxReplicationRequests) {
		return Settings{}, errors.New("replication requests must be 1–1000")
	}
	if s.Pulse != nil && s.Pulse.saturated() {
		if s.Pulse.DurationSec < 1 || s.Pulse.DurationSec > 60 || s.RateMode != rateFixed || s.RPS != 0 || s.Pulse.WriteRPS != 0 || s.AccessPattern == patternDistinct {
			return Settings{}, errors.New("saturated HTTP requires duration_sec 1–60, zero targets, fixed mode and a repeatable access pattern")
		}
		if s.Pulse.SaturateRead && s.Pulse.SaturateWrite && !s.Pulse.Auto && s.Concurrency < 2 {
			return Settings{}, errors.New("combined saturated HTTP requires at least two simultaneous requests")
		}
		s.Requests = 0 // there is no predetermined offer count in saturation
	} else if s.Pulse != nil && s.Pulse.DurationSec != 0 {
		if s.Pulse.DurationSec < 1 || s.Pulse.DurationSec > 60 || s.RateMode != rateFixed {
			return Settings{}, errors.New("timed pulse requires fixed rate and duration_sec 1–60")
		}
		// Duration is the source of truth in this protocol. The old Requests
		// field is retained as the exact number of scheduled offers per phase.
		s.Requests = s.Pulse.DurationSec * (s.RPS + s.Pulse.WriteRPS)
		if s.Requests < 1 || s.Requests > 720000 {
			return Settings{}, errors.New("timed pulse plans at most 720000 offers per phase")
		}
	} else if s.Scenario == "read" && (s.Requests < 100 || s.Requests > 5000) {
		return Settings{}, errors.New("read requests must be 100–5000")
	}
	if s.Pulse != nil && s.Pulse.DurationSec == 0 && s.RateMode != rateUnlimited && s.Requests > 300*(s.RPS+s.Pulse.WriteRPS) {
		return Settings{}, errors.New("maximum pulse offer duration is 300 seconds per phase")
	}
	if s.Scenario == "read" && s.AccessPattern == patternDistinct {
		population := s.ProfileCount - firstBenchmarkProfile + 1
		if s.ProfileCount == 0 {
			population = lastBenchmarkProfile - firstBenchmarkProfile + 1
		}
		if s.Requests > population {
			return Settings{}, fmt.Errorf("distinct access requires at most %d planned offers for this dataset", max(0, population))
		}
	}
	return s, nil
}

func trace(s Settings) []int {
	r := mathrand.New(mathrand.NewPCG(uint64(s.Seed), 0x9e3779b97f4a7c15))
	last := s.ProfileCount
	if last == 0 {
		last = lastBenchmarkProfile
	}
	population := last - firstBenchmarkProfile + 1
	if population <= 0 || s.Requests < 0 || (s.AccessPattern == patternDistinct && s.Requests > population) {
		return nil
	}
	ids := make([]int, s.Requests)
	switch s.AccessPattern {
	case patternDistinct:
		// Choose without replacement; the bounded 5k requests fit 9,999 IDs.
		perm := r.Perm(population)
		for i := range ids {
			ids[i] = firstBenchmarkProfile + perm[i]
		}
	case patternUniform:
		for i := range ids {
			ids[i] = firstBenchmarkProfile + r.IntN(population)
		}
	default:
		// Preserve the original hot-set trace exactly, including its PRNG calls.
		for i := range ids {
			if population <= hotPopulation {
				ids[i] = firstBenchmarkProfile + r.IntN(population)
			} else if r.IntN(10) < 8 {
				ids[i] = firstBenchmarkProfile + r.IntN(hotPopulation)
			} else {
				ids[i] = firstBenchmarkProfile + hotPopulation + r.IntN(population-hotPopulation)
			}
		}
	}
	return ids
}

// WorkloadPlan describes the exact planned IDs, not measured cache outcomes.
// The ordered sequence digest excludes the random cache namespace so the
// same seed and pattern can be compared without claiming identical shard placement.
type WorkloadPlan struct {
	// SaturationPool marks an ordered reusable ring, never a fixed offer count.
	SaturationPool bool          `json:"saturation_pool,omitempty"`
	PlanSHA256     string        `json:"operation_plan_sha256,omitempty"`
	PlannedReads   int           `json:"planned_reads,omitempty"`
	PlannedWrites  int           `json:"planned_writes,omitempty"`
	TraceVersion   string        `json:"trace_version"`
	AccessPattern  AccessPattern `json:"access_pattern"`
	Requests       int           `json:"requests"`
	UniqueProfiles int           `json:"unique_profiles"`
	RepeatRequests int           `json:"repeat_requests"`
	HotRequests    int           `json:"hot_requests"`
	TraceSHA256    string        `json:"trace_sha256"`
}

func workloadPlan(pattern AccessPattern, ids, warmIDs []int) WorkloadPlan {
	h := sha256.New()
	var raw [4]byte
	hot := 0
	for _, id := range ids {
		binary.BigEndian.PutUint32(raw[:], uint32(id))
		_, _ = h.Write(raw[:]) // hash.Hash never returns an error
		if id < firstBenchmarkProfile+hotPopulation {
			hot++
		}
	}
	return WorkloadPlan{TraceVersion: traceVersion, AccessPattern: pattern, Requests: len(ids), UniqueProfiles: len(warmIDs), RepeatRequests: len(ids) - len(warmIDs), HotRequests: hot, TraceSHA256: hex.EncodeToString(h.Sum(nil))}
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
	Pulse               *PulseResult         `json:"pulse,omitempty"`
	Mode                string               `json:"mode"`
	Requests            int                  `json:"requests"`
	Success             int                  `json:"success"`
	Errors              int                  `json:"errors"`
	DurationMS          float64              `json:"duration_ms"`
	RPS                 float64              `json:"rps"`
	P50MS               float64              `json:"p50_ms"`
	P95MS               float64              `json:"p95_ms"`
	P99MS               float64              `json:"p99_ms"`
	DBSelects           int64                `json:"db_selects"`
	PGSelects           int64                `json:"pg_selects"`
	Hits                int                  `json:"hits"`
	Misses              int                  `json:"misses"`
	HitRate             float64              `json:"hit_rate"`
	PGWork              *PGWork              `json:"pg_work,omitempty"`
	PGWorkIssue         string               `json:"pg_work_issue,omitempty"`
	LatencyDistribution *LatencyDistribution `json:"latency_distribution,omitempty"`
}

// Live is the cumulative measured progress of the active HTTP phase.
type Live struct {
	Pulse     *PulseResult `json:"pulse,omitempty"`
	Mode      string       `json:"mode"`
	Completed int          `json:"completed"`
	Success   int          `json:"success"`
	Errors    int          `json:"errors"`
	ElapsedMS float64      `json:"elapsed_ms"`
	RPS       float64      `json:"rps"`
	P95MS     float64      `json:"p95_ms"`
	Hits      int          `json:"hits"`
	Misses    int          `json:"misses"`
	DBSelects int64        `json:"db_selects"`
}

type livePhase struct {
	mode         string
	started      time.Time
	ended        time.Time
	values       []float64
	observations []phaseObservation
	errors       int
	hits, misses int
	dbSelects    int64
}

// Run is the published snapshot of the current or most recent experiment.
type Run struct {
	Deployment      *DeploymentReceipt `json:"deployment,omitempty"`
	Database        *DatabaseConfig    `json:"database,omitempty"`
	ID              string             `json:"id,omitempty"`
	StartedAt       string             `json:"started_at,omitempty"`
	FinishedAt      string             `json:"finished_at,omitempty"`
	Series          []PhaseSeries      `json:"series,omitempty"`
	Topology        *Topology          `json:"topology,omitempty"`
	TopologyStartAt string             `json:"topology_start_at,omitempty"`
	TopologyEnd     *Topology          `json:"topology_end,omitempty"`
	TopologyEndAt   string             `json:"topology_end_at,omitempty"`
	TopologyStatus  string             `json:"topology_status,omitempty"`
	NetworkChecks   []NetworkCheck     `json:"network_checks,omitempty"`
	WarmPreparation *WarmPreparation   `json:"warm_preparation,omitempty"`
	Stress          *StressSummary     `json:"stress,omitempty"`

	WorkloadPlan       *WorkloadPlan      `json:"workload_plan,omitempty"`
	ReplicationPlan    *ReplicationPlan   `json:"replication_plan,omitempty"`
	WriteAck           *AckStats          `json:"write_ack,omitempty"`
	ReplicationResults []ReplicationStats `json:"replication_results,omitempty"`
	WriteObservations  []WriteObservation `json:"write_observations,omitempty"`
	State              string             `json:"state"`
	CancelRequested    bool               `json:"cancel_requested,omitempty"`
	Phase              string             `json:"phase"`
	Completed          int                `json:"completed"`
	Total              int                `json:"total"`
	Settings           Settings           `json:"settings"`
	Results            []Result           `json:"results"`
	Error              string             `json:"error,omitempty"`
	Live               *Live              `json:"live,omitempty"`
}

type stats struct {
	PGUpdates  *int64          `json:"pg_updates,omitempty"`
	AppSelects *int64          `json:"app_selects"`
	PGSelects  *int64          `json:"pg_selects"`
	PGWork     *pgWorkSnapshot `json:"pg_work"`
}

type sample struct {
	completedAt time.Duration
	elapsed     time.Duration
	hash        [sha256.Size]byte
	source      string
	selects     int64
	err         error
}

// Service owns the run lifecycle and only accesses the profile service over HTTP.
type Service struct {
	deployment         *DeploymentReceipt
	profileCount       int
	pulse              *pulseRecorder
	cpConn             *grpc.ClientConn
	cp                 cp.ControlPlaneAPIClient
	gateways           map[string][]regionalGateway
	replicationProxies map[string][]string
	base               string
	control            string
	toxi               string
	client             *http.Client
	mu                 sync.Mutex
	run                Run
	done               chan struct{}
	cancel             context.CancelFunc
	history            []Run
	journalPath        string
	journalStatus      JournalStatus
	live               *livePhase
}

// New constructs a service with a fixed, internal HTTP destination.
func New(base string) (*Service, error) { return NewWithNetwork(base, "", "") }

// NewWithNetwork separates measured HTTP and control traffic and configures a fixed proxy admin endpoint.
func NewWithNetwork(base, control, toxi string) (*Service, error) {
	if control == "" {
		control = base
	}
	for _, endpoint := range []string{base, control, toxi} {
		if endpoint == "" && toxi == "" && endpoint != base {
			continue
		}
		u, err := url.Parse(endpoint)
		if endpoint == "" && toxi == "" {
			continue
		}
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, errors.New("invalid workload or control endpoint")
		}
	}
	if base == "" || control == "" {
		return nil, errors.New("missing profile endpoint")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = pulseMax
	transport.MaxConnsPerHost = pulseMax
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Service{base: strings.TrimRight(base, "/"), control: strings.TrimRight(control, "/"), toxi: strings.TrimRight(toxi, "/"), client: client, run: Run{State: "idle", Results: []Result{}}}, nil
}

func (s *Service) current() Run {
	s.mu.Lock()
	out := s.run
	out.Results = append([]Result{}, out.Results...)
	out.Series = append([]PhaseSeries{}, out.Series...)
	out.WriteObservations = append([]WriteObservation(nil), out.WriteObservations...)
	out.NetworkChecks = append([]NetworkCheck(nil), out.NetworkChecks...)
	var values []float64
	var observations []phaseObservation
	var liveElapsed time.Duration
	if p := s.live; p != nil {
		end := p.ended
		if end.IsZero() {
			end = time.Now()
		}
		elapsed := end.Sub(p.started)
		liveElapsed = elapsed
		observations = append([]phaseObservation(nil), p.observations...)
		values = append([]float64(nil), p.values...)
		completed := len(values) + p.errors
		out.Live = &Live{Mode: p.mode, Completed: completed, Success: len(values), Errors: p.errors, ElapsedMS: float64(elapsed) / float64(time.Millisecond), Hits: p.hits, Misses: p.misses, DBSelects: p.dbSelects}
		if elapsed > 0 {
			out.Live.RPS = float64(completed) / elapsed.Seconds()
		}
	}
	var capture *pulseRecorder
	if p := s.pulse; p != nil {
		capture = p.capture()
	}
	s.mu.Unlock()
	if capture != nil {
		live, series, _, _ := capture.snapshot(false)
		series.Partial = true
		out.Live = &live
		out.Series = append(out.Series, series)
		if capture.approximate && live.Pulse.OfferedMS != nil {
			out.Completed = min(out.Total, out.Completed+int(*live.Pulse.OfferedMS))
		}
	}
	// Sorting outside the mutex prevents UI reads from delaying measured requests.
	if out.Live != nil && out.Live.Pulse == nil {
		sort.Float64s(values)
		out.Live.P95MS = percentile(values, 95)
		out.Series = append(out.Series, phaseSeries(out.Live.Mode, observations, liveElapsed, true))
	}
	return out
}

func (s *Service) phase(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.run.Phase = name
	s.live = nil
}

func (s *Service) beginMeasurement(start time.Time, capacity int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live = &livePhase{mode: s.run.Phase, started: start, values: make([]float64, 0, capacity), observations: make([]phaseObservation, 0, capacity)}
}

func (s *Service) endMeasurement(end time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live != nil {
		s.live.ended = end
	}
}

func (s *Service) progress(item sample, measured bool, valid bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.run.Completed++
	if measured && s.live != nil {
		s.live.observations = append(s.live.observations, observe(item, valid))
		if item.err != nil || !valid {
			s.live.errors++
		} else {
			s.live.values = append(s.live.values, float64(item.elapsed)/float64(time.Millisecond))
			s.live.dbSelects += item.selects
			if item.source == "hit" {
				s.live.hits++
			}
			if item.source == "miss" {
				s.live.misses++
			}
		}
	}
}

func (s *Service) finish(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		if s.run.CancelRequested && errors.Is(err, context.Canceled) && !errors.Is(err, errNetworkCleanup) {
			s.run.State = "cancelled"
		} else {
			s.run.State = "error"
			s.run.Error = err.Error()
		}
	} else {
		s.run.State = "done"
		s.run.Phase = "done"
	}
	if p := s.live; p != nil {
		end := p.ended
		if end.IsZero() {
			end = time.Now()
		}
		s.run.Series = append(s.run.Series, phaseSeries(p.mode, p.observations, end.Sub(p.started), true))
	}
	if s.pulse != nil {
		live, series := s.pulse.live(s.run.Series)
		s.run.Series = series
		if s.pulse.approximate && live.Pulse.OfferedMS != nil {
			s.run.Completed = min(s.run.Total, s.run.Completed+int(*live.Pulse.OfferedMS))
		}
		s.pulse = nil
	}
	s.run.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	s.live = nil
	s.cancel = nil
	s.rememberRunLocked()
	close(s.done)
}

func (s *Service) start(ctx context.Context, settings Settings) (Run, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.run.State == "running" {
		return s.run, false
	}
	settings.ProfileCount = s.profileCount
	var ids, warmIDs []int
	var plan *WorkloadPlan
	if settings.Scenario == "read" {
		pool := settings
		saturated := settings.Pulse != nil && settings.Pulse.saturated()
		if saturated {
			pool.Requests = 10000
		}
		ids = trace(pool)
		warmIDs = unique(ids)
		summary := workloadPlan(settings.AccessPattern, ids, warmIDs)
		if saturated {
			summary.TraceVersion = "pcg-profile-id-ring-v1"
			summary.SaturationPool = true
		} else if settings.Pulse != nil {
			h := sha256.New()
			var raw [13]byte
			cursor := newPulseCursor(settings, ids)
			for o, ok := cursor.next(); ok; o, ok = cursor.next() {
				if o.write {
					raw[0] = 1
					summary.PlannedWrites++
				} else {
					raw[0] = 0
					summary.PlannedReads++
				}
				binary.BigEndian.PutUint32(raw[1:5], uint32(o.id))
				binary.BigEndian.PutUint64(raw[5:], uint64(o.due))
				h.Write(raw[:])
			}
			summary.PlanSHA256 = hex.EncodeToString(h.Sum(nil))
		}
		plan = &summary
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	runID := hex.EncodeToString(nonce[:])
	namespace := "bench-" + runID
	s.live = nil
	s.run = Run{Deployment: s.deployment, ID: runID, StartedAt: time.Now().UTC().Format(time.RFC3339Nano), State: "running", Phase: "warming_db", Total: len(warmIDs) + 3*len(ids), Settings: settings, Results: []Result{}, WorkloadPlan: plan}
	if settings.Scenario == "replication" {
		s.run.Phase = "preparing_replication"
		s.run.Total = settings.Requests
	}
	if settings.Scenario == "stress" {
		s.run.Phase = "preparing_stress"
		s.run.Total = settings.Stress.planned()
		s.run.Stress = emptyStress(*settings.Stress)
	}
	if settings.Pulse != nil {
		s.run.Total = 3 * settings.Requests
		if settings.Pulse.saturated() {
			s.run.Total = 3 * settings.Pulse.DurationSec * 1000
		}
	}
	s.done = make(chan struct{})
	runCtx, cancel := context.WithTimeout(ctx, 18*time.Minute)
	s.cancel = cancel
	go func() {
		defer cancel()
		if settings.Scenario == "read" && s.profileCount > 0 {
			d, e := s.databaseConfig(runCtx)
			if e != nil {
				s.finish(e)
				return
			}
			s.mu.Lock()
			s.run.Database = &d
			s.mu.Unlock()
			if err := s.deployment.verifyDatabase(d); err != nil {
				s.finish(err)
				return
			}
		}
		if s.cp != nil {
			t := s.topology(runCtx)
			s.mu.Lock()
			s.run.Topology = &t
			s.run.TopologyStartAt = time.Now().UTC().Format(time.RFC3339Nano)
			s.run.TopologyStatus = "start_only"
			if !t.Ready {
				s.run.TopologyStatus = "unavailable"
			}
			s.mu.Unlock()
			if err := runCtx.Err(); err != nil {
				s.finish(err)
				return
			}
			if !t.Ready {
				s.finish(errors.New(t.Error))
				return
			}
		}
		if err := s.deployment.verifyTopology(s.run.Topology); err != nil {
			s.finish(err)
			return
		}
		err := s.runWithNetwork(runCtx, settings, ids, warmIDs, namespace)
		if err == nil && s.cp != nil {
			after := s.topology(runCtx)
			s.mu.Lock()
			s.run.TopologyEnd, s.run.TopologyEndAt = &after, time.Now().UTC().Format(time.RFC3339Nano)
			switch {
			case !after.Ready:
				s.run.TopologyStatus = "unavailable"
			case !sameTopology(s.run.Topology, &after):
				s.run.TopologyStatus = "changed"
			default:
				s.run.TopologyStatus = "matched"
			}
			topologyStatus := s.run.TopologyStatus
			s.mu.Unlock()
			if runCtx.Err() != nil {
				err = runCtx.Err()
			} else if topologyStatus != "matched" {
				err = errors.New("topology changed or became unavailable during benchmark")
			}
		}
		s.finish(err)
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.control+"/stats"+statsSuffix(ctx), nil)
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

func (s *Service) play(ctx context.Context, settings Settings, ids []int, mode, namespace string, measured bool, reference map[int][sha256.Size]byte) ([]sample, time.Duration) {
	// Dispatch in trace order, with bounded in-flight concurrency. When overloaded
	// the global dispatch rate drops instead of accumulating an unbounded queue.
	out := make([]sample, len(ids))
	sem := make(chan struct{}, settings.Concurrency)
	var wg sync.WaitGroup
	// Measurement is independent of pacing. Unlimited immediately refills
	// free concurrency slots and records the same HTTP samples as fixed.
	paced := measured && settings.RateMode != rateUnlimited
	var interval time.Duration
	if paced {
		interval = time.Second / time.Duration(settings.RPS)
	}
	began := time.Now()
	if measured {
		s.beginMeasurement(began, len(ids))
	}
	next := began
loop:
	for i, id := range ids {
		if ctx.Err() != nil {
			break
		}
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
		if ctx.Err() != nil {
			<-sem
			break
		}
		if paced {
			next = time.Now().Add(interval)
		}
		wg.Go(func() {
			defer func() { <-sem }()
			out[i] = s.request(ctx, mode, namespace, settings.View, id)
			out[i].completedAt = time.Since(began)
			valid := true
			if reference != nil {
				hash, ok := reference[id]
				valid = ok && hash == out[i].hash
			}
			s.progress(out[i], measured, valid)
		})
	}
	wg.Wait()
	ended := time.Now()
	if measured {
		s.endMeasurement(ended)
	}
	return out, ended.Sub(began)
}

func percentile(values []float64, percent int) float64 {
	if len(values) == 0 {
		return 0
	}
	return values[(len(values)*percent+99)/100-1]
}

func (s *Service) execute(ctx context.Context, settings Settings, ids, warmIDs []int, namespace string) error {
	warm, _ := s.play(ctx, settings, warmIDs, "direct", namespace, false, nil)
	for _, item := range warm {
		if item.err != nil {
			return fmt.Errorf("database warmup: %w", item.err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.verifyMeasuredNetwork(ctx, "prepared", settings.Network); err != nil {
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
		var liveReference map[int][sha256.Size]byte
		if phase != "direct" {
			liveReference = reference
		}
		samples, elapsed := s.play(ctx, settings, ids, mode, namespace, true, liveReference)
		if err := ctx.Err(); err != nil {
			return err
		}
		after, err := s.stats(ctx)
		if err != nil {
			return fmt.Errorf("%s after: %w", phase, err)
		}
		result := Result{Mode: phase, Requests: len(ids), DurationMS: float64(elapsed) / float64(time.Millisecond), DBSelects: *after.AppSelects - *before.AppSelects, PGSelects: *after.PGSelects - *before.PGSelects}
		result.PGWork, result.PGWorkIssue = pgWorkDelta(before.PGWork, after.PGWork, result.PGSelects)
		var values []float64
		observations := make([]phaseObservation, 0, len(samples))
		var headerSelects int64
		var firstError error
		for i, item := range samples {
			if item.err != nil {
				observations = append(observations, observe(item, false))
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
				observations = append(observations, observe(item, false))
				result.Errors++
				if firstError == nil {
					firstError = errors.New("profile response differs from direct baseline")
				}
				continue
			}
			result.Success++
			observations = append(observations, observe(item, true))
			if item.source == "hit" {
				result.Hits++
			}
			if item.source == "miss" {
				result.Misses++
			}
			values = append(values, float64(item.elapsed)/float64(time.Millisecond))
		}
		sort.Float64s(values)
		result.LatencyDistribution = summarizeLatency(values)
		result.P50MS = percentile(values, 50)
		result.P95MS = percentile(values, 95)
		result.P99MS = percentile(values, 99)
		result.RPS = float64(len(ids)) / elapsed.Seconds()
		if result.Hits+result.Misses > 0 {
			result.HitRate = float64(result.Hits) / float64(result.Hits+result.Misses)
		}
		series := phaseSeries(phase, observations, elapsed, false)
		s.mu.Lock()
		s.run.Results = append(s.run.Results, result)
		s.run.Series = append(s.run.Series, series)
		s.live = nil
		s.mu.Unlock()
		if result.Errors > 0 {
			return fmt.Errorf("%s: %d unsuccessful responses: %w", phase, result.Errors, firstError)
		}
		if result.DBSelects != headerSelects || result.PGSelects != headerSelects {
			return fmt.Errorf("%s: SQL counters disagree (HTTP=%d app=%d PostgreSQL=%d); another request or counter reset may have contaminated the run", phase, headerSelects, result.DBSelects, result.PGSelects)
		}
		// Count agreement alone cannot establish trustworthy PostgreSQL
		// observations after a known stats reset or statement eviction.
		switch result.PGWorkIssue {
		case "reset_or_eviction", "counter_decreased", "counter_inconsistent":
			return fmt.Errorf("%s: PostgreSQL observations invalid (%s)", phase, result.PGWorkIssue)
		}
		// Verify active toxics outside the timed interval, before the next
		// phase. The final warm boundary is checked before cleanup.
		if phase != "warm" {
			if err := s.verifyMeasuredNetwork(ctx, "after_"+phase, settings.Network); err != nil {
				return err
			}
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
	mux.HandleFunc("GET /topology", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, s.topology(r.Context())) })
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /runs/current", func(w http.ResponseWriter, _ *http.Request) { reply(w, 200, s.current()) })
	mux.HandleFunc("GET /runs/history", func(w http.ResponseWriter, _ *http.Request) { reply(w, 200, s.runHistory()) })
	mux.HandleFunc("GET /runs/history/status", func(w http.ResponseWriter, _ *http.Request) { reply(w, 200, s.journalStorageStatus()) })
	mux.HandleFunc("GET /runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !validRunID(id) {
			reply(w, 400, map[string]string{"error": "invalid run ID"})
			return
		}
		run, ok := s.archivedRun(id)
		if !ok {
			reply(w, 404, map[string]string{"error": "run not found in history"})
			return
		}
		reply(w, 200, run)
	})
	mux.HandleFunc("POST /runs/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !validRunID(id) {
			reply(w, 400, map[string]string{"error": "invalid run ID"})
			return
		}
		if !s.cancelRun(id) {
			reply(w, 409, map[string]string{"error": "run is not active"})
			return
		}
		reply(w, 202, map[string]any{"id": id, "cancel_requested": true})
	})
	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		var settings Settings
		if err := decoder.Decode(&settings); err != nil || !errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
			reply(w, 400, map[string]string{"error": "invalid settings JSON"})
			return
		}
		settings.ProfileCount = s.profileCount
		settings, err := settings.defaults()
		if err != nil {
			reply(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if settings.Scenario == "stress" {
			if s.cp == nil || len(s.gateways) == 0 {
				reply(w, 400, map[string]string{"error": "stress requires configured regional gateways and control plane"})
				return
			}
			for _, region := range settings.Stress.ReadRegions {
				if len(s.gateways[region]) == 0 {
					reply(w, 400, map[string]string{"error": "unknown stress read region"})
					return
				}
			}
		}
		if settings.Scenario == "replication" && len(s.gateways) < 2 {
			reply(w, 400, map[string]string{"error": "replication requires configured regional gateways"})
			return
		}
		for region := range settings.Network.ReplicationRTTMS {
			if len(s.replicationProxies[region]) == 0 {
				reply(w, 400, map[string]string{"error": "unknown replication delay target"})
				return
			}
		}
		// Freeze every configured link, including explicit zero-delay defaults,
		// into the published experiment settings.
		if len(s.replicationProxies) > 0 {
			if settings.Network.ReplicationRTTMS == nil {
				settings.Network.ReplicationRTTMS = make(map[string]int, len(s.replicationProxies))
			}
			for region := range s.replicationProxies {
				settings.Network.ReplicationRTTMS[region] = settings.Network.ReplicationRTTMS[region]
			}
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
