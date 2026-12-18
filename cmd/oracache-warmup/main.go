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
	Mode            string  `json:"mode"`
	ElapsedSeconds  float64 `json:"elapsed_seconds"`
	SnapshotBytes   int64   `json:"snapshot_bytes,omitempty"`
	SHA256          string  `json:"sha256,omitempty"`
	Generation      string  `json:"generation,omitempty"`
	PartitionCount  uint32  `json:"partition_count,omitempty"`
	VerifiedRegions int     `json:"verified_regions,omitempty"`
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
	mode := flags.String("mode", "", "batch-put, snapshot, or fetch a prepared snapshot partition")
	file := flags.String("file", "", "input NDJSON dump")
	endpoint := flags.String("gateway", "", "master Gateway address for batch-put")
	var verifyEndpoints []string
	flags.Func("verify-gateway", "private regional Gateway to verify after BatchPut (repeat per region)", func(value string) error {
		if value == "" {
			return fmt.Errorf("Gateway address is required")
		}
		verifyEndpoints = append(verifyEndpoints, value)
		return nil
	})
	partitions := flags.Uint("partitions", 0, "partition count (default: 128 for a bundle, 1 for BatchPut)")
	rows := flags.Int("batch-rows", 128, "maximum entries per BatchPut")
	output := flags.String("snapshot", "", "output filename for a standalone checkpoint")
	dir := flags.String("output-dir", "", "directory for a snapshot bundle or staged partition")
	manifestURL := flags.String("manifest-url", "", "source manifest URL for fetch")
	generation := flags.String("generation", "", "expected snapshot generation for fetch")
	partitionID := flags.Uint("partition", 0, "partition ID for fetch")
	maxBytes := flags.Int64("max-bytes", 0, "Store budget in bytes, must match the Storage Node")
	maxVersions := flags.Int("max-versions", 0, "Store version limit, must match the Storage Node")
	timeout := flags.Duration("timeout", 30*time.Minute, "overall operation timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *timeout <= 0 {
		return fmt.Errorf("want flags only and a positive -timeout")
	}
	if *mode != "batch-put" && len(verifyEndpoints) != 0 {
		return fmt.Errorf("-verify-gateway requires -mode=batch-put")
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	start := time.Now()
	report := result{Mode: *mode}
	if *mode == "fetch" {
		if *manifestURL == "" || *generation == "" || *dir == "" || *partitionID >= uint(partition.DefaultCount) {
			return fmt.Errorf("fetch requires -manifest-url, -generation, -output-dir and a valid -partition")
		}
		manifest, entry, err := warmup.FetchPartition(ctx, *manifestURL, *generation, uint32(*partitionID), *dir)
		if err != nil {
			return err
		}
		report.Rows, report.SnapshotBytes, report.SHA256 = entry.Rows, entry.Size, entry.SHA256
		report.Generation, report.PartitionCount = manifest.Generation, manifest.PartitionCount
		report.ElapsedSeconds = time.Since(start).Seconds()
		return json.NewEncoder(out).Encode(report)
	}
	if *file == "" {
		return fmt.Errorf("provide -file and choose -mode=batch-put or -mode=snapshot")
	}
	if *partitions == 0 {
		*partitions = 1
		if *mode == "snapshot" && *dir != "" {
			*partitions = uint(partition.DefaultCount)
		}
	}
	if *partitions > uint(partition.DefaultCount) {
		return fmt.Errorf("-partitions must be in [1,%d]", partition.DefaultCount)
	}
	switch *mode {
	case "batch-put":
		if *endpoint == "" {
			return fmt.Errorf("batch-put requires -gateway")
		}
	case "snapshot":
		if (*dir == "") == (*output == "") || (*output != "" && *partitions != 1) {
			return fmt.Errorf("snapshot requires -output-dir for a bundle or -snapshot for a single checkpoint")
		}
	default:
		return fmt.Errorf("unknown mode, use batch-put or snapshot")
	}
	in, err := os.Open(*file)
	if err != nil {
		return err
	}
	defer in.Close()
	switch {
	case *mode == "snapshot" && *dir != "":
		var manifest warmup.Manifest
		manifest, report.Stats, err = warmup.BuildBundle(ctx, in, *dir, uint32(*partitions), store.Config{MaxBytes: *maxBytes, MaxVersions: *maxVersions})
		if err == nil {
			report.Generation, report.PartitionCount = manifest.Generation, manifest.PartitionCount
			for _, entry := range manifest.Partitions {
				report.SnapshotBytes += entry.Size
			}
		}
	case *mode == "snapshot":
		var data []byte
		data, report.Stats, err = warmup.Snapshot(ctx, in, store.Config{MaxBytes: *maxBytes, MaxVersions: *maxVersions})
		if err == nil {
			err = writeSnapshot(*output, data)
			if err == nil {
				report.SnapshotBytes = int64(len(data))
				report.SHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
			}
		}
	default:
		conn, dialErr := dialGateway(*endpoint)
		if dialErr != nil {
			return dialErr
		}
		defer conn.Close()
		options := warmup.BatchOptions{Partitions: uint32(*partitions), Rows: *rows}
		report.Stats, err = warmup.Batch(ctx, in, pb.NewCacheGatewayClient(conn), options)
		if err == nil {
			for _, endpoint := range verifyEndpoints {
				if err = verifyRegion(ctx, in, endpoint, options); err != nil {
					err = fmt.Errorf("verify regional Gateway %d: %w", report.VerifiedRegions+1, err)
					break
				}
				report.VerifiedRegions++
			}
		}
	}
	report.ElapsedSeconds = time.Since(start).Seconds()
	return errors.Join(err, json.NewEncoder(out).Encode(report))
}

func dialGateway(endpoint string) (*grpc.ClientConn, error) {
	return grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(), grpc.WithDisableRetry())
}

func verifyRegion(ctx context.Context, dump io.ReadSeeker, endpoint string, options warmup.BatchOptions) error {
	conn, err := dialGateway(endpoint)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewCacheGatewayClient(conn)
	// After every key has been observed, check the entire cold set again.
	// This catches early entries evicted while the rest were still arriving.
	for range 2 {
		if _, err := dump.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("rewind dump: %w", err)
		}
		if err := warmup.VerifyBatch(ctx, dump, client, options); err != nil {
			return err
		}
	}
	return nil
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
