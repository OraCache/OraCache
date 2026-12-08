package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	cpb "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/statestore"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
	"google.golang.org/grpc"
)

const warmupPayload = 8 << 10

// TestFileWarmup performs the same load over the real two-region data path.
// Set ORACACHE_WARMUP_BENCH_MIB for larger loads. TempDir owns every data file.
func TestFileWarmup(t *testing.T) {
	rows := 96
	batchRows, outboxLimit := 10, 32
	if value := os.Getenv("ORACACHE_WARMUP_BENCH_MIB"); value != "" {
		mib, err := strconv.Atoi(value)
		if err != nil || mib < 1 || mib > 512 {
			t.Fatal("ORACACHE_WARMUP_BENCH_MIB must be 1..512")
		}
		rows = mib * (1 << 20) / warmupPayload
		batchRows, outboxLimit = 100, 512
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.ndjson")
	size := writeWarmupDump(t, path, rows)
	budget := int64(rows)*(warmupPayload+256) + (2 << 20)

	t.Run("BatchPut", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cluster := newWarmupCluster(t, ctx, budget, outboxLimit)
		a := cluster.start(t, 0, "", "")
		waitRaftScenario(t, ctx, "master write route", func() bool {
			if cluster.poller.Refresh(ctx) != nil {
				return false
			}
			_, err := cluster.poller.Router.WriteLeader(0)
			return err == nil
		})
		input, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer input.Close()
		type batchResult struct {
			stats warmup.Stats
			err   error
			at    time.Time
		}
		finished := make(chan struct{})
		var ingested batchResult
		started := time.Now()
		go func() {
			defer close(finished)
			stats, err := warmup.Batch(ctx, input, cluster.client, warmup.BatchOptions{Partitions: 1, Rows: batchRows})
			ingested = batchResult{stats: stats, err: err, at: time.Now()}
		}()
		defer func() {
			cancel()
			<-finished
		}()
		// Hold B until A fills its outbox so every run exercises admission
		// failure, partial BatchPut and recovery while streaming the dump.
		waitRaftScenario(t, ctx, "outbox full while B is stopped", func() bool {
			return a.Store().Stats().Keys == outboxLimit
		})
		overload := time.Since(started)
		b := cluster.start(t, 1, "", "")
		first, replicated := waitForWarmupRows(t, ctx, b, rows)
		<-finished
		if ingested.err != nil || ingested.stats.Rows != int64(rows) || ingested.stats.Retries == 0 {
			t.Fatalf("batch import result: %+v, %v", ingested.stats, ingested.err)
		}
		if a.Store().Stats().Keys != rows {
			t.Fatal("master discarded imported keys")
		}
		checkWarmupValues(t, a, rows)
		checkWarmupValues(t, b, rows)
		t.Logf("warmup mode=batch rows=%d payload_bytes=%d dump_bytes=%d retries=%d replay_rows=%d overload_s=%.6f a_applied_s=%.6f b_first_s=%.6f b_applied_s=%.6f b_transfer_s=%.6f",
			rows, ingested.stats.PayloadBytes, size, ingested.stats.Retries, ingested.stats.Existing,
			overload.Seconds(), ingested.at.Sub(started).Seconds(), first.Sub(started).Seconds(),
			replicated.Sub(started).Seconds(), replicated.Sub(first).Seconds())
	})

	t.Run("Snapshot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cluster := newWarmupCluster(t, ctx, budget, outboxLimit)
		source := filepath.Join(dir, "store.snapshot")
		digest, encoded, buildTime := buildWarmupFile(t, path, source, budget)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.ServeFile(w, r, source)
		}))
		defer server.Close()
		var replica *node.Node
		for i, region := range []string{"a", "b"} {
			target := filepath.Join(dir, region+".snapshot")
			started := time.Now()
			downloadWarmupFile(t, ctx, server, target, encoded)
			downloaded := time.Now()
			member := cluster.start(t, i, target, digest)
			restored := time.Now()
			waitRaftScenario(t, ctx, region+" bootstrap and Raft readiness", func() bool {
				state := member.Status()
				return state.Ready && state.SnapshotIndex > 0
			})
			ready := time.Now()
			checkWarmupValues(t, member, rows)
			if i == 1 {
				replica = member
			}
			if err := os.Remove(target); err != nil {
				t.Fatal(err)
			}
			t.Logf("warmup mode=snapshot region=%s rows=%d payload_bytes=%d dump_bytes=%d snapshot_bytes=%d build_s=%.6f transfer_s=%.6f restore_s=%.6f raft_ready_s=%.6f total_s=%.6f",
				region, rows, rows*warmupPayload, size, encoded, buildTime.Seconds(), downloaded.Sub(started).Seconds(),
				restored.Sub(downloaded).Seconds(), ready.Sub(restored).Seconds(), ready.Sub(started).Seconds())
		}
		waitRaftScenario(t, ctx, "write route after snapshot bootstrap", func() bool {
			if cluster.poller.Refresh(ctx) != nil {
				return false
			}
			_, err := cluster.poller.Router.WriteLeader(0)
			return err == nil
		})
		update, err := cluster.client.Put(ctx, &pb.PutRequest{Key: warmupKey(0), Data: []byte("live delta")})
		if err != nil || update.GetStatus() != pb.PutStatus_PUT_STATUS_OK || update.GetRev() <= uint64(rows) {
			t.Fatalf("write after snapshot bootstrap: %v, %v", update, err)
		}
		waitRaftScenario(t, ctx, "new write reaches B without replaying the seed", func() bool {
			current := replica.Store().Peek(warmupKey(0), 0)
			seed := replica.Store().Peek(warmupKey(0), 1)
			return current.Version.Rev == update.GetRev() && string(current.Version.Data) == "live delta" &&
				seed.Status == store.GetHit && len(seed.Version.Data) == warmupPayload
		})
	})
}

type warmupCluster struct {
	ctx     context.Context
	regions [2]node.Config
	poller  *gateway.Poller
	client  pb.CacheGatewayClient
}

func newWarmupCluster(t *testing.T, ctx context.Context, maxBytes int64, outboxLimit int) *warmupCluster {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	memory := statestore.NewMemory()
	cpListener := raftTestListener(t)
	cpServer := grpc.NewServer()
	cpb.RegisterControlPlaneAPIServer(cpServer, cpapi.New(memory, cpapi.WithLogger(logger)))
	go cpServer.Serve(cpListener)
	t.Cleanup(cpServer.Stop)
	config := &cpconfig.Config{Revision: 1, PartitionCount: 1,
		Regions: []cpconfig.Region{{ID: "a", Role: cpconfig.RegionRoleMaster}, {ID: "b", Role: cpconfig.RegionRoleSlave}}}
	cluster := &warmupCluster{ctx: ctx}
	for i, region := range []string{"a", "b"} {
		client, raft := raftTestListener(t), raftTestListener(t)
		peer := node.Peer{ID: 1, NodeID: region + "-1", ClientAddr: client.Addr().String(), RaftURL: "http://" + raft.Addr().String() + "/raft"}
		config.Nodes = append(config.Nodes, cpconfig.Node{ID: peer.NodeID, Region: region, Address: peer.ClientAddr})
		config.Partitions = append(config.Partitions, cpconfig.PartitionAssignment{Region: region, LeaderNodeID: peer.NodeID, ReplicaNodeIDs: []string{peer.NodeID}})
		cluster.regions[i] = node.Config{Region: region, GroupID: region + "/0/warmup", PeerID: peer.ID, NodeID: peer.NodeID, Peers: []node.Peer{peer},
			GRPCListener: client, RaftListener: raft, CPAddr: cpListener.Addr().String(), Store: store.Config{MaxBytes: maxBytes},
			ConfigPullInterval: 25 * time.Millisecond, HeartbeatInterval: 25 * time.Millisecond, TickInterval: 15 * time.Millisecond,
			ElectionTicks: 10, SnapshotEntries: 16384, Logger: logger}
	}
	cluster.regions[0].Replication = replication.Config{TargetRegion: "b", OutboxLimit: outboxLimit}
	cluster.regions[1].Replication = replication.Config{SourceRegion: "a", SourceGroupID: cluster.regions[0].GroupID}
	if err := memory.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	router := testRouter(t, "a")
	cluster.poller = gateway.NewPoller(cpb.NewControlPlaneAPIClient(raftTestClient(t, cpListener)), router, "warmup")
	cluster.poller.Logger, cluster.poller.RPCTimeout = logger, 300*time.Millisecond
	listener := raftTestListener(t)
	_, stopGateway := serveGateway(listener, cluster.poller, cpmetrics.NewRegistry(), logger)
	t.Cleanup(stopGateway)
	cluster.client = pb.NewCacheGatewayClient(raftTestClient(t, listener))
	return cluster
}

func (c *warmupCluster) start(t *testing.T, index int, path, digest string) *node.Node {
	t.Helper()
	cfg := c.regions[index]
	cfg.BootstrapSnapshot, cfg.BootstrapSnapshotSHA256 = path, digest
	member, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(c.ctx)
	finished := make(chan error, 1)
	go func() { finished <- member.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-finished; err != nil {
			t.Error(err)
		}
	})
	return member
}

func waitForWarmupRows(t *testing.T, ctx context.Context, member *node.Node, rows int) (time.Time, time.Time) {
	t.Helper()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	var first time.Time
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("replica reached %d/%d rows", member.Store().Stats().Keys, rows)
		case <-ticker.C:
			count := member.Store().Stats().Keys
			now := time.Now()
			if first.IsZero() && count > 0 {
				first = now
			}
			if count == rows {
				return first, now
			}
		}
	}
}

func writeWarmupDump(t *testing.T, path string, rows int) int64 {
	t.Helper()
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	dest := bufio.NewWriter(out)
	encoder := json.NewEncoder(dest)
	data := bytes.Repeat([]byte{0x9b}, warmupPayload)
	for i := range rows {
		data[0] = byte(i % 251)
		row := struct {
			Key  string `json:"key"`
			Data []byte `json:"data"`
		}{warmupKey(i), data}
		if err := encoder.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := dest.Flush(); err != nil {
		t.Fatal(err)
	}
	size, err := out.Seek(0, io.SeekCurrent)
	if err != nil {
		t.Fatal(err)
	}
	return size
}

func warmupKey(i int) string { return fmt.Sprintf("profile:%08d", i) }

func checkWarmupValues(t *testing.T, member *node.Node, rows int) {
	t.Helper()
	if member.Store().Stats().Keys != rows {
		t.Fatalf("got %d rows, want %d", member.Store().Stats().Keys, rows)
	}
	for i := range rows {
		value := member.Store().Peek(warmupKey(i), 0)
		if value.Status != store.GetHit || len(value.Version.Data) != warmupPayload || value.Version.Data[0] != byte(i%251) {
			t.Fatalf("incorrect row %d", i+1)
		}
	}
}

func buildWarmupFile(t *testing.T, input, target string, budget int64) (string, int64, time.Duration) {
	t.Helper()
	file, err := os.Open(input)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	started := time.Now()
	data, _, err := warmup.Snapshot(t.Context(), file, store.Config{MaxBytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, data, 0600); err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	return digest, int64(len(data)), time.Since(started)
}

func downloadWarmupFile(t *testing.T, ctx context.Context, server *httptest.Server, path string, size int64) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("snapshot source: %s", response.Status)
	}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(file, io.LimitReader(response.Body, size+1))
	closeErr := file.Close()
	if err != nil || closeErr != nil || n != size {
		t.Fatalf("downloaded %d/%d bytes: copy=%v close=%v", n, size, err, closeErr)
	}
}
