package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/profiledemo"
	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func getenv(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
func run() error {
	dsn := os.Getenv("DB_DSN")
	if dsn == "" {
		return errors.New("DB_DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return errors.New("invalid PostgreSQL configuration")
	}
	defer db.Close()
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(32)
	db.SetConnMaxIdleTime(5 * time.Minute)
	conn, err := grpc.NewClient(getenv("GATEWAY_ADDR", "api-gateway:28080"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return errors.New("invalid Gateway configuration")
	}
	defer conn.Close()
	count, err := profiledemo.ParseProfileCount(os.Getenv("PROFILE_COUNT"))
	if err != nil {
		return err
	}
	h := profiledemo.HandlerWithProfileCount(db, pb.NewCacheGatewayClient(conn), getenv("GATEWAY_ROUTES", "http://api-gateway:9466/routes"), count)
	srv := http.Server{Addr: getenv("LISTEN", ":8080"), Handler: h, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second, WriteTimeout: 8 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errs := make(chan error, 1)
	go func() { errs <- srv.ListenAndServe() }()
	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(c)
	}
}
func main() {
	if err := run(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("profile service stopped", "error", err)
		os.Exit(1)
	}
}
