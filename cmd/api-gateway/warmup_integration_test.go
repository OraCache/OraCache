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
// Set ORACACHE_WARMUP_BENCH_MIB for larger loads and ORACACHE_WARMUP_NETWORK
// for asymmetric WAN links. TempDir owns every data file.
func TestFileWarmup(t *testing.T) {
	network, err := warmupNetworkFor(os.Getenv("ORACACHE_WARMUP_NETWORK"))
	if err != nil {
		t.Fatal(err)
	}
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
	if network.name != "" {
		outboxLimit = 128
		t.Logf("network=%s source_a_rtt_ms=%d source_a_mbps=%d source_b_rtt_ms=%d source_b_mbps=%d outbox_rtt_ms=%d outbox_mbps=%d",
			network.name, network.from[0].rtt.Milliseconds(), network.from[0].mbps,
			network.from[1].rtt.Milliseconds(), network.from[1].mbps, network.outbox.rtt.Milliseconds(), network.outbox.mbps)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.ndjson")
	size := writeWarmupDump(t, path, rows)
	budget := int64(rows)*(warmupPayload+256) + (2 << 20)

	t.Run("BatchPut", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cluster := newWarmupCluster(t, ctx, budget, outboxLimit, network.outbox)
		a := cluster.start(t, 0, "", "")
		var b *node.Node
		if network.name != "" {
			b = cluster.start(t, 1, "", "")
			waitRaftScenario(t, ctx, "B ready before WAN import", func() bool {
				return b.Status().Ready
			})
		}
		waitRaftScenario(t, ctx, "master write route", func() bool {
			if cluster.poller.Refresh(ctx) != nil {
				return false
			}
			_, err := cluster.poller.Router.WriteLeader(0)
			return err == nil
		})
		var server *httptest.Server
		var sourceDownload time.Duration
		if network.name != "" {
			server = serveWarmupObject(path, network.from[0])
			defer server.Close()
			sourceDownload = measureWarmupDownload(t, ctx, server, size)
		}
		var source io.ReadCloser
		started := time.Now()
		var err error
		if server == nil {
			source, err = os.Open(path)
		} else {
			source, err = readWarmupObject(ctx, server)
		}
		if err != nil {
			t.Fatal(err)
		}
		input := &warmupObservedInput{ReadCloser: source}
		defer input.Close()
		type batchResult struct {
			stats warmup.Stats
			err   error
			at    time.Time
		}
		finished := make(chan struct{})
		var ingested batchResult
		go func() {
			defer close(finished)
			stats, err := warmup.Batch(ctx, input, cluster.client, warmup.BatchOptions{Partitions: 1, Rows: batchRows})
			ingested = batchResult{stats: stats, err: err, at: time.Now()}
		}()
		defer func() {
			cancel()
			<-finished
		}()
		// Current replication bounds retention and resyncs a lagging
		// replica. It no longer blocks master writes when the outbox fills.
		// Prove the whole import finishes before the offline replica starts,
		// then verify every row after it catches up through a snapshot.
		var replicaStart time.Duration
		if b == nil {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-finished:
			}
			if ingested.err != nil || a.Store().Stats().Keys != rows {
				t.Fatalf("master import with replica offline: %+v, %v", ingested.stats, ingested.err)
			}
			replicaStart = time.Since(started)
			b = cluster.start(t, 1, "", "")
		}
		first, replicated := waitForWarmupRows(t, ctx, b, rows, finished, func() error { return ingested.err })
		<-finished
		if ingested.err != nil || ingested.stats.Rows != int64(rows) || input.bytes != size || input.end.IsZero() {
			t.Fatalf("batch import result: %+v, %v", ingested.stats, ingested.err)
		}
		if a.Store().Stats().Keys != rows {
			t.Fatal("master discarded imported keys")
		}
		if network.name != "" && rows <= outboxLimit && replicated.Sub(first) < time.Duration(rows-2)*network.outbox.rtt {
			t.Fatal("outbox replication bypassed the WAN delay")
		}
		checkWarmupValues(t, a, rows)
		checkWarmupValues(t, b, rows)
		t.Logf("warmup mode=batch rows=%d payload_bytes=%d dump_bytes=%d retries=%d replay_rows=%d replica_start_s=%.6f source_http_s=%.6f source_read_s=%.6f a_applied_s=%.6f b_first_s=%.6f b_applied_s=%.6f b_transfer_s=%.6f",
			rows, ingested.stats.PayloadBytes, size, ingested.stats.Retries, ingested.stats.Existing,
			replicaStart.Seconds(), sourceDownload.Seconds(), input.end.Sub(started).Seconds(),
			ingested.at.Sub(started).Seconds(), first.Sub(started).Seconds(),
			replicated.Sub(started).Seconds(), replicated.Sub(first).Seconds())
	})

	t.Run("Snapshot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cluster := newWarmupCluster(t, ctx, budget, outboxLimit, network.outbox)
		source := filepath.Join(dir, "store.snapshot")
		digest, encoded, buildTime := buildWarmupFile(t, path, source, budget)
		var members [2]*node.Node
		allStarted := time.Now()
		for i, region := range []string{"a", "b"} {
			server := serveWarmupObject(source, network.from[i])
			defer server.Close()
			target := filepath.Join(dir, region+".snapshot")
			started := time.Now()
			downloadWarmupFile(t, ctx, server, target, encoded)
			downloaded := time.Now()
			if downloaded.Sub(started) < network.from[i].rtt+network.from[i].transmit(encoded) {
				t.Fatal("snapshot download bypassed the WAN link")
			}
			member := cluster.start(t, i, target, digest)
			restored := time.Now()
			waitRaftScenario(t, ctx, region+" bootstrap and Raft readiness", func() bool {
				state := member.Status()
				return state.Ready && state.SnapshotIndex > 0
			})
			ready := time.Now()
			members[i] = member
			if err := os.Remove(target); err != nil {
				t.Fatal(err)
			}
			t.Logf("warmup mode=snapshot region=%s rows=%d payload_bytes=%d dump_bytes=%d snapshot_bytes=%d build_s=%.6f transfer_s=%.6f restore_s=%.6f raft_ready_s=%.6f total_s=%.6f",
				region, rows, rows*warmupPayload, size, encoded, buildTime.Seconds(), downloaded.Sub(started).Seconds(),
				restored.Sub(downloaded).Seconds(), ready.Sub(restored).Seconds(), ready.Sub(started).Seconds())
		}
		t.Logf("warmup mode=snapshot_total regions_sequential_s=%.6f", time.Since(allStarted).Seconds()+buildTime.Seconds())
		for _, member := range members {
			checkWarmupValues(t, member, rows)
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
			current := members[1].Store().Peek(warmupKey(0), 0)
			seed := members[1].Store().Peek(warmupKey(0), 1)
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

func newWarmupCluster(t *testing.T, ctx context.Context, maxBytes int64, outboxLimit int, outbox warmupLink) *warmupCluster {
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
		if i == 1 && outbox.rtt > 0 {
			proxy := raftTestListener(t)
			server := serveWarmupReplicationLink(proxy, raftTestClient(t, client), outbox)
			t.Cleanup(server.Stop)
			peer.ClientAddr = proxy.Addr().String()
		}
		config.Nodes = append(config.Nodes, cpconfig.Node{ID: peer.NodeID, Region: region, Address: peer.ClientAddr})
		config.Partitions = append(config.Partitions, cpconfig.PartitionAssignment{Region: region, LeaderNodeID: peer.NodeID, ReplicaNodeIDs: []string{peer.NodeID}})
		cluster.regions[i] = node.Config{Region: region, GroupID: region + "/0/warmup", PeerID: peer.ID, NodeID: peer.NodeID, Peers: []node.Peer{peer},
			GRPCListener: client, RaftListener: raft, CPAddr: cpListener.Addr().String(), Store: store.Config{MaxBytes: maxBytes},
			ConfigPullInterval: 25 * time.Millisecond, HeartbeatInterval: 25 * time.Millisecond, TickInterval: 15 * time.Millisecond,
			ElectionTicks: 10, SnapshotEntries: 16384, Logger: logger}
	}
	cluster.regions[0].Replication = replication.Config{TargetRegions: []string{"b"}, OutboxLimit: outboxLimit}
	cluster.regions[1].Replication = replication.Config{SourceRegion: "a", SourceGroupID: cluster.regions[0].GroupID}
	if err := memory.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	router := testRouter(t, "a")
	cluster.poller = gateway.NewPoller(cpb.NewControlPlaneAPIClient(raftTestClient(t, cpListener)), router, "warmup")
	cluster.poller.Logger, cluster.poller.RPCTimeout = logger, 300*time.Millisecond
	listener := raftTestListener(t)
	_, stopGateway := serveGateway(listener, cluster.poller, cpmetrics.NewRegistry(), logger, false, 0)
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

func waitForWarmupRows(t *testing.T, ctx context.Context, member *node.Node, rows int, finished <-chan struct{}, importError func() error) (time.Time, time.Time) {
	t.Helper()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	var first time.Time
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("replica reached %d/%d rows", member.Store().Stats().Keys, rows)
		case <-finished:
			if err := importError(); err != nil {
				t.Fatalf("import stopped after B received %d/%d rows: %v", member.Store().Stats().Keys, rows, err)
			}
			finished = nil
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
	body, err := readWarmupObject(ctx, server)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(file, io.LimitReader(body, size+1))
	closeErr := file.Close()
	if err != nil || closeErr != nil || n != size {
		t.Fatalf("downloaded %d/%d bytes: copy=%v close=%v", n, size, err, closeErr)
	}
}

func measureWarmupDownload(t *testing.T, ctx context.Context, server *httptest.Server, size int64) time.Duration {
	t.Helper()
	started := time.Now()
	body, err := readWarmupObject(ctx, server)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	n, err := io.Copy(io.Discard, io.LimitReader(body, size+1))
	if err != nil || n != size {
		t.Fatalf("downloaded %d/%d dump bytes: %v", n, size, err)
	}
	return time.Since(started)
}
