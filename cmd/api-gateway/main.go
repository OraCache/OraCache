// api-gateway — PoC target Gateway. Он периодически тянет состав кластера из
// Control Plane и держит routing map: локальный лидер региона для GET и лидер
// master-региона для PUT. Данные кэша он не хранит и в CP не обращается на
// каждом запросе: CP недоступен — Gateway работает по последнему удачному
// снимку.
//
// С флагом -listen Gateway пересылает клиентские RPC в storage-node.
// Диагностика доступна через /routes, /healthz и /metrics.
package main

import (
	"context"
	"encoding/json"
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
	gatewayv1 "github.com/OraCache/oracache/gen/gateway/v1"
	membershipv1 "github.com/OraCache/oracache/gen/membership/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/warmup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const defaultStatusListen = "127.0.0.1:9466"

func main() {
	var (
		region         = flag.String("region", "", "local region of this gateway")
		nodeID         = flag.String("node-id", "", "gateway identifier reported to Control Plane")
		cpAddr         = flag.String("cp-addr", "127.0.0.1:50052", "Control Plane API address")
		pollInterval   = flag.Duration("poll-interval", gateway.DefaultPollInterval, "config pull interval")
		rpcTimeout     = flag.Duration("rpc-timeout", gateway.DefaultRPCTimeout, "single CP RPC timeout")
		bidiPending    = flag.Int("storage-bidi-pending", 0, "maximum outstanding calls per storage stream (0: default 256)")
		bidi           = flag.Bool("storage-bidi", false, "forward GET/PUT over internal Storage streams")
		listen         = flag.String("listen", "", "client gRPC address (empty serves diagnostics only)")
		statusListen   = flag.String("status-listen", defaultStatusListen, `HTTP address for /routes, /healthz and /metrics ("none" disables)`)
		warmupManifest = flag.String("warmup-manifest", "", "local snapshot manifest to require before opening client gRPC")
		warmupReplicas = flag.Int("warmup-replicas", defaultWarmupReplicas, "ready voters required per group when a warmup manifest is set")
	)
	flag.Parse()
	if *bidiPending < 0 || (*bidiPending != 0 && !*bidi) {
		fmt.Fprintln(os.Stderr, "-storage-bidi-pending must be nonnegative and requires -storage-bidi when nonzero")
		os.Exit(2)
	}
	if *region == "" || *nodeID == "" {
		fmt.Fprintln(os.Stderr, "-region and -node-id are required")
		os.Exit(2)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	var manifest warmup.Manifest
	if *warmupManifest != "" {
		if *warmupReplicas <= 0 {
			fmt.Fprintln(os.Stderr, "-warmup-replicas must be positive")
			os.Exit(2)
		}
		var err error
		manifest, err = warmup.ReadManifest(*warmupManifest)
		if err != nil {
			logger.Error("load warmup manifest", "error", err)
			os.Exit(2)
		}
	}

	router, err := gateway.NewRouter(*region)
	if err != nil {
		logger.Error("create router", "region", *region, "error", err)
		os.Exit(1)
	}
	conn, err := grpc.NewClient(*cpAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig())
	if err != nil {
		logger.Error("dial cp", "address", *cpAddr, "error", err)
		os.Exit(1)
	}
	defer conn.Close()

	poller := gateway.NewPoller(controlplanev1.NewControlPlaneAPIClient(conn), router, *nodeID)
	poller.Admin = spb.NewShardAdminClient(conn)
	metrics := cpmetrics.NewRegistry()
	metrics.RegisterProcessCollectors()
	poller.Metrics = gateway.NewMetrics(metrics.Prometheus())
	poller.Interval = *pollInterval
	poller.RPCTimeout = *rpcTimeout
	poller.Logger = logger

	var stopStatus func()
	if *statusListen != "" && *statusListen != "none" {
		statusListener, err := net.Listen("tcp", *statusListen)
		if err != nil {
			logger.Error("status listen", "address", *statusListen, "error", err)
			os.Exit(1)
		}
		stopStatus = serveStatus(statusListener, router, metrics, *region, logger)
	} else {
		stopStatus = func() {}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	defer stopStatus()

	var serveErr <-chan error
	if *listen != "" {
		if manifest.Generation != "" {
			logger.Info("waiting for cold warmup before opening client gRPC",
				"generation", manifest.Generation, "partitions", manifest.PartitionCount, "ready_voters_per_group", *warmupReplicas)
		}
		listener, err := openClientListener(ctx, *listen, poller, manifest, *warmupReplicas)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Error("client gRPC listen", "address", *listen, "error", err)
			os.Exit(1)
		}
		done, stopRPC := serveGateway(listener, poller, metrics, logger, *bidi, *bidiPending)
		defer stopRPC()
		serveErr = done
		logger.Info("api-gateway client endpoint listening", "address", listener.Addr().String())
	}

	logger.Info("api-gateway started",
		"region", *region,
		"node_id", *nodeID,
		"cp_addr", *cpAddr,
		"poll_interval", poller.Interval.String(),
	)
	pollerDone := make(chan error, 1)
	go func() { pollerDone <- poller.Run(ctx) }()
	var runErr error
	select {
	case runErr = <-pollerDone:
	case runErr = <-serveErr:
		stop()
		<-pollerDone
	}
	if runErr != nil && !errors.Is(runErr, grpc.ErrServerStopped) {
		logger.Error("api-gateway stopped", "error", runErr)
		os.Exit(1)
	}
}

func serveGateway(listener net.Listener, poller *gateway.Poller, metrics *cpmetrics.Metrics, logger *slog.Logger, bidi bool, bidiPending int) (<-chan error, func()) {
	forwarder := &gateway.Forwarder{Bidi: bidi, BidiPending: bidiPending, Router: poller.Router, Logger: logger, OnRouteChange: poller.RequestRefresh, Metrics: poller.Metrics}
	opts := []grpc.ServerOption{grpc.MaxRecvMsgSize(16 << 20), grpc.UnaryInterceptor(cpmetrics.CacheRPCInterceptor(metrics.Prometheus()))}
	if bidi {
		opts = append(opts, grpc.StatsHandler(gateway.PayloadStats{}))
	}
	server := grpc.NewServer(opts...)
	gatewayv1.RegisterCacheGatewayServer(server, forwarder)
	if poller.Admin != nil {
		spb.RegisterShardAdminServer(server, &gateway.ShardAdmin{Client: poller.Admin})
	}
	membershipv1.RegisterMembershipAdminServer(server, &gateway.MembershipForwarder{Router: poller.Router})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	return done, func() {
		stopped := make(chan struct{})
		go func() {
			server.GracefulStop()
			close(stopped)
		}()
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-stopped:
		case <-timer.C:
			server.Stop()
			<-stopped
		}
		forwarder.Close()
	}
}

// newStatusHandler собирает диагностические эндпоинты routing map.
func newStatusHandler(router *gateway.Router, metrics *cpmetrics.Metrics) http.Handler {
	mux := http.NewServeMux()
	metrics.RegisterGaugeFunc("oracache_gateway_partitions_without_route", "Partitions without a route in the applied Gateway map.", func(context.Context) ([]cpmetrics.GaugeSample, error) {
		snapshot := router.Routes()
		if !snapshot.Ready() {
			return nil, nil
		}
		return []cpmetrics.GaugeSample{
			{Labels: map[string]string{"operation": "get"}, Value: float64(snapshot.MissingReads())},
			{Labels: map[string]string{"operation": "put"}, Value: float64(snapshot.MissingWrites())},
		}, nil
	})
	metrics.RegisterGaugeFunc("oracache_gateway_config_revision", "Revision of the applied Gateway map.", func(context.Context) ([]cpmetrics.GaugeSample, error) {
		snapshot := router.Routes()
		if !snapshot.Ready() {
			return nil, nil
		}
		return []cpmetrics.GaugeSample{{Value: float64(snapshot.Revision)}}, nil
	})
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/routes", func(w http.ResponseWriter, _ *http.Request) {
		snapshot := router.Routes()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		_ = encoder.Encode(snapshot)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if !router.Routes().Ready() {
			http.Error(w, "routing map not loaded\n", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

// serveStatus обслуживает диагностические эндпоинты routing map на переданном
// listener'е. Возвращает функцию остановки; вызов её безопасен повторно.
func serveStatus(listener net.Listener, router *gateway.Router, metrics *cpmetrics.Metrics, region string, logger *slog.Logger) func() {
	mux := newStatusHandler(router, metrics)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			logger.Error("status server stopped", "address", listener.Addr().String(), "error", err)
		}
	}()
	logger.Info("api-gateway status listening",
		"address", listener.Addr().String(),
		"region", region,
		"status", healthStatus(router),
	)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	}
}

func healthStatus(router *gateway.Router) string {
	if router.Routes().Ready() {
		return "ready"
	}
	return "no-config"
}
