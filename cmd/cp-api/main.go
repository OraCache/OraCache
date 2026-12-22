// cp-api обслуживает stateless API Control Plane по plaintext gRPC.
//
// По умолчанию используется in-memory PoC. Для общего состояния CP API
// поддерживает etcd за той же границей statestore.Store.
//
// Метрики Control Plane отдаются отдельным HTTP-портом в формате Prometheus
// text exposition. Пустая строка в -metrics-listen отключает endpoint.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/statestore"
	"google.golang.org/grpc"
)

const defaultMetricsListen = "127.0.0.1:9464"

func newServer(ctx context.Context, store statestore.Store, logger *slog.Logger, opts ...cpapi.Option) (*grpc.Server, *cpapi.Server, error) {
	api := cpapi.New(store, append([]cpapi.Option{cpapi.WithLogger(logger)}, opts...)...)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(16 << 20))
	controlplanev1.RegisterControlPlaneAPIServer(server, api)
	if err := api.RegisterShards(ctx, server); err != nil {
		return nil, nil, err
	}
	return server, api, nil
}

func listenMetrics(address string) (net.Listener, error) {
	if address == "" {
		return nil, nil
	}
	return net.Listen("tcp", address)
}

func serveMetrics(listener net.Listener, api *cpapi.Server, logger *slog.Logger) {
	api.Metrics().RegisterProcessCollectors()
	mux := http.NewServeMux()
	mux.Handle("/metrics", api.Metrics().Handler())
	mux.HandleFunc("GET /discovery/storage-nodes", api.StorageDiscovery)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) {
			logger.Error("metrics server stopped", "address", listener.Addr(), "error", err)
		}
	}()
	logger.Info("cp-api metrics listening", "address", listener.Addr().String())
}

func main() {
	var options storeOptions
	flag.StringVar(&options.backend, "store", "memory", "StateStore backend: memory or etcd")
	flag.StringVar(&options.endpoints, "etcd-endpoints", "http://127.0.0.1:2379", "comma-separated etcd endpoints (-store etcd)")
	flag.StringVar(&options.prefix, "etcd-prefix", "/oracache", "etcd namespace (-store etcd)")
	flag.StringVar(&options.configPath, "config", "", "JSON snapshot for an empty store")
	flag.DurationVar(&options.nodeTTL, "node-ttl", cpapi.DefaultNodeTTL, "node liveness TTL without heartbeat")
	flag.BoolVar(&options.devCluster, "dev-cluster", false, "bootstrap a synthetic 2-region, 2-node-per-region, 128-partition cluster")
	listen := flag.String("listen", "127.0.0.1:50052", "plaintext gRPC listen address (use port 0 for an ephemeral port)")
	metricsListen := flag.String("metrics-listen", defaultMetricsListen, `HTTP listen address for metrics, health and storage discovery ("none" disables)`)
	flag.StringVar(&options.membershipFile, "membership-state", "", "optional Raft membership checkpoint file for storage discovery (memory store)")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected positional arguments")
		os.Exit(2)
	}
	if *metricsListen == "none" {
		*metricsListen = ""
	}

	if options.devCluster && options.configPath != "" {
		fmt.Fprintln(os.Stderr, "-dev-cluster and -config are mutually exclusive")
		os.Exit(2)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *listen, *metricsListen, options, logger); err != nil && ctx.Err() == nil {
		logger.Error("cp-api stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, listen, metricsListen string, options storeOptions, logger *slog.Logger) error {
	// newServer claims the shard coordinator in etcd. Bind both ports first
	// so a local startup failure cannot displace the serving process.
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return fmt.Errorf("gRPC listen: %w", err)
	}
	defer listener.Close()
	metrics, err := listenMetrics(metricsListen)
	if err != nil {
		return fmt.Errorf("metrics listen: %w", err)
	}
	if metrics != nil {
		defer metrics.Close()
	}

	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	store, revision, closeStore, err := openStore(startup, options)
	cancel()
	if err != nil {
		return err
	}
	defer closeStore()

	server, api, err := newServer(ctx, store, logger, cpapi.WithNodeTTL(options.nodeTTL))
	if err != nil {
		return fmt.Errorf("initialize shard catalog: %w", err)
	}
	defer api.Close()
	if ctx.Err() != nil {
		return nil
	}
	if metrics != nil {
		serveMetrics(metrics, api, logger)
	}

	// The coordinator shares ctx, so pending reconciliation also stops
	// while gRPC drains the handlers waiting for it.
	stopServer := context.AfterFunc(ctx, server.GracefulStop)
	defer stopServer()

	logger.Info("cp-api listening", "address", listener.Addr().String(), "store", options.backend, "config_revision", revision)
	return server.Serve(listener)
}
