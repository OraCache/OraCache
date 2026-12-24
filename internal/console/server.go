package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path"
	"regexp"
	"strings"
	"sync"
	"time"

	cp "github.com/OraCache/oracache/gen/controlplane/v1"
	cache "github.com/OraCache/oracache/gen/gateway/v1"
	member "github.com/OraCache/oracache/gen/membership/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var identifier = regexp.MustCompile(`^[a-z][a-z0-9-]{0,47}$`)

type Region struct {
	ID       string      `json:"id"`
	Gateway  string      `json:"gateway"`
	GRPCUI   string      `json:"grpcui,omitempty"`
	Routes   string      `json:"routes"`
	MapPoint *[2]float64 `json:"point,omitempty"`
}

type Config struct {
	Profile       string
	ControlPlane  string
	Regions       []Region
	Prometheus    string
	Grafana       string
	GrafanaProbe  string
	Provisioner   string
	BenchmarkURL  string
	ProfilesURL   string
	ProviderToken string
	Image         string
	Network       string
	OperationFile string
	Version       string
	WriteEnabled  bool
	DockerWrites  bool
}

type gatewayClients struct {
	cache      cache.CacheGatewayClient
	membership member.MembershipAdminClient
}

type Server struct {
	cfg           Config
	cp            cp.ControlPlaneAPIClient
	regions       map[string]gatewayClients
	http          *http.Client
	conns         []*grpc.ClientConn
	journal       *journal
	work          chan operationRequest
	mutationSlots chan struct{}
	benchmarkMu   sync.Mutex
	rateMu        sync.Mutex
	rateWindow    time.Time
	rateCount     int
	mu            sync.RWMutex
	snapshot      snapshot
	events        []event
}

func New(cfg Config) (*Server, error) {
	if cfg.ControlPlane == "" || len(cfg.Regions) == 0 || len(cfg.Regions) > 8 {
		return nil, errors.New("configure a Control Plane and one to eight regions")
	}
	for _, endpoint := range []string{cfg.Prometheus, cfg.Grafana, cfg.GrafanaProbe, cfg.Provisioner, cfg.BenchmarkURL, cfg.ProfilesURL} {
		if endpoint != "" && !validEndpoint(endpoint) {
			return nil, errors.New("invalid configured HTTP endpoint")
		}
	}
	history, err := openJournal(cfg.OperationFile)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, regions: make(map[string]gatewayClients),
		http: &http.Client{Timeout: 4 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}}, journal: history, work: make(chan operationRequest, 8), mutationSlots: make(chan struct{}, 4)}
	connected := false
	defer func() {
		if !connected {
			s.Close()
		}
	}()
	control, err := s.dial(cfg.ControlPlane)
	if err != nil {
		return nil, err
	}
	s.cp = cp.NewControlPlaneAPIClient(control)
	for _, region := range cfg.Regions {
		if _, duplicate := s.regions[region.ID]; duplicate || !identifier.MatchString(region.ID) ||
			region.Routes != "" && !validEndpoint(region.Routes) {
			return nil, errors.New("invalid region configuration")
		}
		if p := region.MapPoint; p != nil && (p[0] < -180 || p[0] > 180 || p[1] < -90 || p[1] > 90) {
			return nil, errors.New("region point must contain longitude and latitude")
		}
		conn, err := s.dial(region.Gateway)
		if err != nil {
			return nil, err
		}
		s.regions[region.ID] = gatewayClients{cache.NewCacheGatewayClient(conn), member.NewMembershipAdminClient(conn)}
	}
	s.snapshot = snapshot{Control: "connecting", Docker: "connecting", Monitoring: "connecting"}
	connected = true
	return s, nil
}

func (s *Server) dial(address string) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(), grpc.WithDisableRetry())
	if err != nil {
		return nil, fmt.Errorf("configure gRPC client: %w", err)
	}
	s.conns = append(s.conns, conn)
	return conn, nil
}

func (s *Server) Close() {
	for _, conn := range s.conns {
		_ = conn.Close()
	}
}

func (s *Server) Run(ctx context.Context) {
	var group sync.WaitGroup
	group.Go(func() {
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()
		for {
			s.refresh(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	group.Go(func() { s.runOperations(ctx) })
	group.Wait()
}

func (s *Server) Handler(assets fs.FS) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /api/v1/config", func(w http.ResponseWriter, _ *http.Request) {
		respond(w, http.StatusOK, map[string]any{"profile": s.cfg.Profile, "regions": s.cfg.Regions,
			"grafana": s.cfg.Grafana, "version": s.cfg.Version, "write_enabled": s.cfg.WriteEnabled,
			"benchmark_enabled": s.cfg.BenchmarkURL != "" && s.cfg.ProfilesURL != "", "docker_writes": s.cfg.DockerWrites, "image": s.cfg.Image, "network": s.cfg.Network})
	})
	mux.HandleFunc("GET /api/v1/snapshot", s.getSnapshot)
	mux.HandleFunc("GET /api/v1/benchmark/runs/current", s.benchmark)
	mux.HandleFunc("GET /api/v1/benchmark/runs/history", s.benchmark)
	mux.HandleFunc("GET /api/v1/benchmark/runs/history/status", s.benchmark)
	mux.HandleFunc("GET /api/v1/benchmark/runs/{id}", s.limit(s.benchmark))
	mux.HandleFunc("POST /api/v1/benchmark/runs/{id}/cancel", s.limit(s.benchmark))
	mux.HandleFunc("GET /api/v1/benchmark/topology", s.benchmark)
	mux.HandleFunc("POST /api/v1/benchmark/runs", s.limit(s.benchmark))
	mux.HandleFunc("GET /api/v1/benchmark/profiles/{id}", s.limit(s.benchmark))
	mux.HandleFunc("POST /api/v1/benchmark/profiles/{id}", s.limit(s.benchmark))
	mux.HandleFunc("POST /api/v1/benchmark/profile-freshness", s.limit(s.benchmark))
	mux.HandleFunc("POST /api/v1/data/{method}", s.limit(s.data))
	mux.HandleFunc("POST /api/v1/compare", s.limit(s.compare))
	mux.HandleFunc("POST /api/v1/profile/{direction}", s.limit(convertProfile))
	mux.HandleFunc("GET /api/v1/operations", s.listOperations)
	mux.HandleFunc("POST /api/v1/operations", s.limit(s.submitOperation))
	mux.HandleFunc("GET /api/v1/infrastructure/{resource}", s.infrastructure)
	mux.HandleFunc("GET /api/v1/infrastructure/containers/{id}/{resource}", s.limit(s.infrastructure))
	if err := s.registerGRPCUI(mux); err != nil {
		return nil, err
	}
	files := http.FileServerFS(assets)
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			fail(w, http.StatusNotFound, "Unknown API endpoint")
			return
		}
		if r.URL.Path == "/" || path.Ext(r.URL.Path) != "" {
			files.ServeHTTP(w, r)
			return
		}
		index, err := fs.ReadFile(assets, "index.html")
		if err != nil {
			http.Error(w, "Console assets unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(index)
	})
	return localHTTP(mux), nil
}

func (s *Server) limit(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.allowRequest(time.Now()) {
			w.Header().Set("Retry-After", "1")
			fail(w, http.StatusTooManyRequests, "Console request limit reached")
			return
		}
		select {
		case s.mutationSlots <- struct{}{}:
			defer func() { <-s.mutationSlots }()
			next(w, r)
		default:
			fail(w, http.StatusTooManyRequests, "Too many concurrent requests")
		}
	}
}

func (s *Server) allowRequest(now time.Time) bool {
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	if now.Sub(s.rateWindow) >= time.Second {
		s.rateWindow, s.rateCount = now, 0
	}
	if s.rateCount >= 16 {
		return false
	}
	s.rateCount++
	return true
}

func ReadRegions(raw string) ([]Region, error) {
	if strings.TrimSpace(raw) == "" {
		raw = `[{"id":"region-a","gateway":"api-gateway:28080","routes":"http://api-gateway:9466/routes","point":[-80,37]},{"id":"region-b","gateway":"api-gateway-b:28080","routes":"http://api-gateway-b:9466/routes","point":[15,49]}]`
	}
	var regions []Region
	if err := json.Unmarshal([]byte(raw), &regions); err != nil {
		return nil, fmt.Errorf("parse regions: %w", err)
	}
	return regions, nil
}

func Assets(directory string) fs.FS { return os.DirFS(directory) }
