package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/OraCache/oracache/internal/loadbenchmark"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("load generator stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	base := os.Getenv("PROFILE_URL")
	if base == "" {
		base = "http://oracache-profiles:8080"
	}
	listen := os.Getenv("LISTEN")
	if listen == "" {
		listen = ":8081"
	}
	svc, err := loadbenchmark.NewWithNetwork(base, os.Getenv("PROFILE_CONTROL_URL"), os.Getenv("TOXIPROXY_URL"))
	if err != nil {
		cancel()
		return err
	}
	defer func() { cancel(); svc.Wait(); svc.CloseTopology() }()
	if err := svc.ConfigureProfileCount(os.Getenv("PROFILE_COUNT")); err != nil {
		return err
	}
	if err := svc.ConfigureDeployment(os.Getenv("BENCHMARK_DEPLOYMENT")); err != nil {
		return err
	}
	if err := svc.ConfigureTopology(os.Getenv("BENCHMARK_CP_ADDR"), os.Getenv("BENCHMARK_REGIONAL_GATEWAYS"), os.Getenv("BENCHMARK_REPLICATION_PROXIES")); err != nil {
		return err
	}
	prepare, stopPrepare := context.WithTimeout(ctx, 15*time.Second)
	err = svc.PrepareNetwork(prepare)
	stopPrepare()
	if err != nil {
		return err
	}
	if err := svc.ConfigureJournal(os.Getenv("BENCHMARK_JOURNAL_PATH")); err != nil {
		return err
	}
	srv := &http.Server{Addr: listen, Handler: svc.Handler(ctx), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	errs := make(chan error, 1)
	go func() { errs <- srv.ListenAndServe() }()
	select {
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("listen: %w", err)
		}
	case <-ctx.Done():
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := srv.Shutdown(shutdown); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}
	}
	return nil
}
