package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/statestore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestServer(t *testing.T) (*grpc.Server, *cpapi.Server) {
	t.Helper()
	server, api, err := newServer(t.Context(), statestore.NewMemory(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(api.Close)
	t.Cleanup(server.Stop)
	return server, api
}

func TestNewServerRegistersControlPlaneAPI(t *testing.T) {
	t.Parallel()
	server, _ := newTestServer(t)
	services := server.GetServiceInfo()
	if _, ok := services["sharding.v1.ShardAdmin"]; !ok {
		t.Fatalf("missing ShardAdmin: %v", services)
	}
	if _, ok := services["controlplane.v1.ControlPlaneAPI"]; !ok {
		t.Fatalf("ControlPlaneAPI is not registered: %v", services)
	}
}

type unavailableShardStore struct {
	*statestore.MemoryStore
	cancel context.CancelFunc
	writes int
}

func (*unavailableShardStore) LoadShards(context.Context) ([]byte, int64, error) {
	return nil, 1, nil // bootstrap marker
}

func (s *unavailableShardStore) SaveShards(_ context.Context, _ int64, data []byte) ([]byte, int64, error) {
	s.writes++
	if s.writes == 3 {
		s.cancel()
	}
	if s.writes > 3 {
		return data, 2, nil // fail the test instead of hanging if cancellation is ignored
	}
	return nil, 0, status.Error(codes.ResourceExhausted, "quota exhausted")
}

func TestCoordinatorRegistrationLogsAndStopsOnShutdown(t *testing.T) {
	cfg, err := cpconfig.LoadFile("../../configs/cp-sharding-compose.json")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := &unavailableShardStore{MemoryStore: statestore.NewMemory(), cancel: cancel}
	if err := store.ApplyConfig(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	var logs strings.Builder
	_, api, err := newServer(ctx, store, slog.New(slog.NewTextHandler(&logs, nil)))
	if err == nil {
		api.Close()
		t.Fatal("started without confirming registration before shutdown")
	}
	if !errors.Is(err, context.Canceled) || store.writes != 3 {
		t.Fatalf("registration attempted %d writes, returned %v", store.writes, err)
	}
	if strings.Count(logs.String(), "registration=true") != 1 || !strings.Contains(logs.String(), "quota exhausted") {
		t.Fatalf("expected one warning with the registration error, got %q", logs.String())
	}
}

func TestListenMetricsSkipsWhenDisabled(t *testing.T) {
	t.Parallel()
	if listener, err := listenMetrics(""); listener != nil || err != nil {
		t.Fatalf("listenMetrics(disabled) = %v, %v, want nil, nil", listener, err)
	}
}

func TestListenMetricsRejectsBusyPort(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	if _, err := listenMetrics(listener.Addr().String()); err == nil {
		t.Fatal("listenMetrics accepted an occupied address")
	}
}

func TestMetricsEndpointExposesRegistry(t *testing.T) {
	t.Parallel()
	_, api := newTestServer(t)
	mux := http.NewServeMux()
	mux.Handle("/metrics", api.Metrics().Handler())

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	body := recorder.Body.String()
	if !strings.Contains(body, "oracache_cp_config_revision") {
		t.Fatalf("metrics body missing CP metrics:\n%s", body)
	}
	if got := recorder.Header().Get("Content-Type"); !strings.Contains(got, "text/plain") {
		t.Fatalf("content-type = %q", got)
	}

	request = httptest.NewRequest(http.MethodPost, "/metrics", nil)
	recorder = httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", recorder.Code)
	}
}
