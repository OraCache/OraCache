package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/OraCache/oracache/internal/loadbenchmark"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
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
	svc, err := loadbenchmark.New(base)
	if err != nil {
		cancel()
		return err
	}
	defer func() { cancel(); svc.Wait() }()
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
