package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/OraCache/oracache/internal/console"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("console stopped", "error", err)
		os.Exit(1)
	}
}

func getenv(name, fallback string) string {
	value, ok := os.LookupEnv(name)
	if ok {
		return value
	}
	return fallback
}

func enabled(name string) bool {
	value, err := strconv.ParseBool(os.Getenv(name))
	return err == nil && value
}

func run(ctx context.Context) error {
	mode := getenv("CONSOLE_MODE", "console")
	token := os.Getenv("CONSOLE_PROVISIONER_TOKEN")
	if file := os.Getenv("CONSOLE_PROVISIONER_TOKEN_FILE"); file != "" {
		data, err := os.ReadFile(file)
		if err != nil {
			return fmt.Errorf("read provisioner credential: %w", err)
		}
		token = strings.TrimSpace(string(data))
	}
	var handler http.Handler
	switch mode {
	case "provisioner":
		var err error
		handler, err = console.Provisioner(console.DockerConfig{
			Socket: getenv("CONSOLE_DOCKER_SOCKET", "/var/run/docker.sock"), Project: os.Getenv("CONSOLE_PROJECT"),
			Network: os.Getenv("CONSOLE_NETWORK"), Image: getenv("CONSOLE_STORAGE_IMAGE", "oracache-cp:local"),
			Token: token, Writes: enabled("CONSOLE_DOCKER_WRITE"),
		})
		if err != nil {
			return err
		}
	case "console":
		regions, err := console.ReadRegions(os.Getenv("CONSOLE_REGIONS"))
		if err != nil {
			return err
		}
		cfg := console.Config{
			ControlPlane: getenv("CONSOLE_CP", "cp-api:28081"), Regions: regions,
			Prometheus:   getenv("CONSOLE_PROMETHEUS", "http://prometheus:9090"),
			Grafana:      getenv("CONSOLE_GRAFANA", "http://127.0.0.1:33000"),
			GrafanaProbe: os.Getenv("CONSOLE_GRAFANA_PROBE"), Provisioner: os.Getenv("CONSOLE_PROVISIONER"),
			BenchmarkURL: os.Getenv("CONSOLE_BENCHMARK_URL"), ProfilesURL: os.Getenv("CONSOLE_PROFILES_URL"),
			ProviderToken: token, Profile: getenv("CONSOLE_PROFILE", "Local Docker"),
			Version: getenv("CONSOLE_VERSION", "dev"), WriteEnabled: enabled("CONSOLE_WRITE"),
			DockerWrites: enabled("CONSOLE_DOCKER_WRITE"), Image: getenv("CONSOLE_STORAGE_IMAGE", "oracache-cp:local"),
			Network: os.Getenv("CONSOLE_NETWORK"), OperationFile: filepath.Join(getenv("CONSOLE_STATE_DIR", ".console-state"), "operations.json"),
		}
		server, err := console.New(cfg)
		if err != nil {
			return err
		}
		defer server.Close()
		handler, err = server.Handler(console.Assets(getenv("CONSOLE_ASSETS", "console/dist")))
		if err != nil {
			return err
		}
		workerCtx, stopWorker := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); server.Run(workerCtx) }()
		defer func() { stopWorker(); <-done }()
	default:
		return errors.New("invalid CONSOLE_MODE")
	}
	server := &http.Server{Addr: getenv("CONSOLE_LISTEN", "127.0.0.1:4080"), Handler: handler,
		ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 12 * time.Second, WriteTimeout: 28 * time.Second,
		IdleTimeout: 40 * time.Second, MaxHeaderBytes: 32 << 10}
	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()
	slog.Info("OraCache Console listening", "mode", mode, "address", server.Addr)
	select {
	case err := <-errs:
		return fmt.Errorf("serve %s: %w", mode, err)
	case <-ctx.Done():
		timeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(timeout); err != nil {
			return fmt.Errorf("shutdown %s: %w", mode, err)
		}
		return nil
	}
}
