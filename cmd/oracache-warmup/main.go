// oracache-warmup imports a dump into the master Gateway or builds a bootstrap snapshot.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type result struct {
	warmup.Stats
	Mode           string  `json:"mode"`
	ElapsedSeconds float64 `json:"elapsed_seconds"`
	SnapshotBytes  int     `json:"snapshot_bytes,omitempty"`
	SHA256         string  `json:"sha256,omitempty"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, stderr io.Writer) error {
	flags := flag.NewFlagSet("oracache-warmup", flag.ContinueOnError)
	flags.SetOutput(stderr)
	mode := flags.String("mode", "", "batch-put or snapshot")
	file := flags.String("file", "", "input NDJSON dump")
	endpoint := flags.String("gateway", "", "master Gateway address for batch-put")
	partitions := flags.Uint("partitions", 1, "Gateway partition count")
	rows := flags.Int("batch-rows", 128, "maximum entries per BatchPut")
	output := flags.String("snapshot", "", "output checkpoint filename for snapshot")
	maxBytes := flags.Int64("max-bytes", 0, "Store budget in bytes, must match the Storage Node")
	maxVersions := flags.Int("max-versions", 0, "Store version limit, must match the Storage Node")
	timeout := flags.Duration("timeout", 30*time.Minute, "overall batch-put timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *file == "" || flags.NArg() != 0 {
		return fmt.Errorf("provide -file and choose -mode=batch-put or -mode=snapshot")
	}
	switch *mode {
	case "batch-put":
		if *endpoint == "" || *timeout <= 0 || *partitions == 0 || *partitions > uint(partition.DefaultCount) {
			return fmt.Errorf("batch-put requires -gateway, a valid -partitions and a positive -timeout")
		}
	case "snapshot":
		if *output == "" {
			return fmt.Errorf("snapshot mode requires -snapshot")
		}
	default:
		return fmt.Errorf("unknown mode, use batch-put or snapshot")
	}
	in, err := os.Open(*file)
	if err != nil {
		return err
	}
	defer in.Close()
	report := result{Mode: *mode}
	start := time.Now()

	if *mode == "snapshot" {
		var data []byte
		data, report.Stats, err = warmup.Snapshot(ctx, in, store.Config{MaxBytes: *maxBytes, MaxVersions: *maxVersions})
		if err == nil {
			err = writeSnapshot(*output, data)
			if err == nil {
				report.SnapshotBytes = len(data)
				report.SHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
			}
		}
	} else {
		conn, dialErr := grpc.NewClient(*endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableServiceConfig(), grpc.WithDisableRetry())
		if dialErr != nil {
			return dialErr
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		report.Stats, err = warmup.Batch(ctx, in, pb.NewCacheGatewayClient(conn),
			warmup.BatchOptions{Partitions: uint32(*partitions), Rows: *rows})
	}
	report.ElapsedSeconds = time.Since(start).Seconds()
	return errors.Join(err, json.NewEncoder(out).Encode(report))
}

func writeSnapshot(path string, data []byte) error {
	temp, err := os.CreateTemp(filepath.Dir(path), ".oracache-snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	_, writeErr := temp.Write(data)
	if err := errors.Join(writeErr, temp.Close()); err != nil {
		return err
	}
	// Publish only a complete file and avoid clobbering an operator's dump.
	return os.Link(temp.Name(), path)
}
