package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cpb "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/statestore"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	warmupTestPartitions = 2
	warmupTestReplicas   = 3
)

func TestPartitionedFileWarmup(t *testing.T) {
	network, err := warmupNetworkFor(os.Getenv("ORACACHE_WARMUP_NETWORK"))
	if err != nil {
		t.Fatal(err)
	}
	rows := 96
	if value := os.Getenv("ORACACHE_PARTITIONED_BENCH_MIB"); value != "" {
		mib, err := strconv.Atoi(value)
		if err != nil || mib < 1 || mib > 128 {
			t.Fatal("ORACACHE_PARTITIONED_BENCH_MIB must be 1..128")
		}
		rows = mib * (1 << 20) / warmupPayload
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.ndjson")
	size := writeWarmupDump(t, path, rows)
	budget := int64(rows)*(warmupPayload+256) + (2 << 20)
	var rowsByPartition [warmupTestPartitions]int
	var keyByPartition [warmupTestPartitions]string
	for i := range rows {
		key := warmupKey(i)
		p := partition.Of(key, warmupTestPartitions)
		rowsByPartition[p]++
		if keyByPartition[p] == "" {
			keyByPartition[p] = key
		}
	}

	t.Run("BatchPut", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cluster := newPartitionedWarmupCluster(t, ctx, budget, "", network.outbox, false)
		cluster.startGroups(t, ctx, nil)
		cluster.openGateway(t, ctx, warmup.Manifest{})

		server := serveWarmupObject(path, network.from[0])
		defer server.Close()
		start := time.Now()
		batchCtx, stopBatch := context.WithCancel(ctx)
		defer stopBatch()
		body, err := readWarmupObject(batchCtx, server)
		if err != nil {
			t.Fatal(err)
		}
		input := &warmupObservedInput{ReadCloser: body}
		defer input.Close()
		type batchResult struct {
			stats warmup.Stats
			err   error
			at    time.Time
		}
		result := make(chan batchResult, 1)
		go func(output chan<- batchResult) {
			defer close(output)
			stats, err := warmup.Batch(batchCtx, input, cluster.client, warmup.BatchOptions{Partitions: warmupTestPartitions, Rows: 100})
			output <- batchResult{stats: stats, err: err, at: time.Now()}
		}(result)
		defer func(done <-chan batchResult) {
			stopBatch()
			<-done
		}(result)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		var allA, firstB, lastBLeader, allB time.Time
		var batch batchResult
		for batch.at.IsZero() || allA.IsZero() || lastBLeader.IsZero() || allB.IsZero() {
			select {
			case <-ctx.Done():
				t.Fatalf("batch got %d/%d rows at B leader", cluster.leaderRows(1), rows)
			case value := <-result:
				batch = value
				if batch.err != nil {
					t.Fatalf("batch: %v", batch.err)
				}
				result = nil
			case <-ticker.C:
				now := time.Now()
				if allA.IsZero() && cluster.regionLoaded(0, rowsByPartition) {
					allA = now
				}
				count := cluster.leaderRows(1)
				if firstB.IsZero() && count > 0 {
					firstB = now
				}
				if lastBLeader.IsZero() && count == rows {
					lastBLeader = now
				}
				if allB.IsZero() && cluster.regionLoaded(1, rowsByPartition) {
					allB = now
				}
			}
		}

		if batch.stats.Rows != int64(rows) || input.bytes != size || input.end.IsZero() {
			t.Fatalf("batch result %v, source %d/%d bytes", batch.stats, input.bytes, size)
		}
		cluster.checkValues(t, rows, rowsByPartition)
		t.Logf("partitioned_warmup mode=batch profile=%s rows=%d useful_bytes=%d source_bytes=%d retries=%d source_read_s=%.6f a_acked_s=%.6f a_all_s=%.6f b_first_s=%.6f b_leaders_s=%.6f b_all_s=%.6f a_to_b_apply_span_s=%.6f",
			network.name, rows, rows*warmupPayload, size, batch.stats.Retries, input.end.Sub(start).Seconds(), batch.at.Sub(start).Seconds(), allA.Sub(start).Seconds(),
			firstB.Sub(start).Seconds(), lastBLeader.Sub(start).Seconds(), allB.Sub(start).Seconds(), lastBLeader.Sub(firstB).Seconds())
	})

	t.Run("Snapshot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		dump, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer dump.Close()
		bundle := filepath.Join(dir, "bundle")
		startBuild := time.Now()
		manifest, stats, err := warmup.BuildBundle(ctx, dump, bundle, warmupTestPartitions, store.Config{MaxBytes: budget})
		if err != nil {
			t.Fatal(err)
		}
		build := time.Since(startBuild)
		if stats.Rows != int64(rows) || stats.PayloadBytes != int64(rows*warmupPayload) {
			t.Fatalf("bundle rows/payload: %v", stats)
		}
		var encoded int64
		for _, part := range manifest.Partitions {
			encoded += part.Size
		}
		cluster := newPartitionedWarmupCluster(t, ctx, budget, manifest.Generation, network.outbox, false)
		var sources [2]*httptest.Server
		for r := range sources {
			sources[r] = servePartitionedWarmupBundle(bundle, network.from[r])
			defer sources[r].Close()
		}
		start := time.Now()
		stages := cluster.startGroups(t, ctx, func(ctx context.Context, group *partitionedWarmupGroup) (string, error) {
			if network.name == "" && rows == 96 && group.region == 1 && group.partition == 1 {
				if err := cluster.checkGateWithMissingPartition(ctx); err != nil {
					return "", err
				}
			}
			staged := filepath.Join(dir, fmt.Sprintf("staged-%d-%d", group.region, group.partition))
			_, _, err := warmup.FetchPartition(ctx, sources[group.region].URL+"/manifest.json", manifest.Generation, group.partition, staged)
			return filepath.Join(staged, "manifest.json"), err
		})
		poller := cluster.openGateway(t, ctx, manifest)
		total := time.Since(start) + build
		cluster.checkValues(t, rows, rowsByPartition)

		for i, stage := range stages {
			group := &cluster.groups[i]
			t.Logf("partitioned_warmup mode=snapshot profile=%s region=%s partition=%d rows=%d snapshot_bytes=%d fetch_s=%.6f restore_s=%.6f first_voter_s=%.6f learners_s=%.6f group_ready_s=%.6f",
				network.name, group.configs[0].Region, group.partition, rowsByPartition[group.partition], manifest.Partitions[group.partition].Size,
				stage.fetch.Seconds(), stage.restore.Seconds(), stage.firstVoter.Seconds(), stage.followers.Seconds(), stage.ready.Sub(start).Seconds())
		}
		t.Logf("partitioned_warmup mode=snapshot-total profile=%s rows=%d useful_bytes=%d bundle_bytes_per_region=%d build_s=%.6f total_s=%.6f",
			network.name, rows, rows*warmupPayload, encoded, build.Seconds(), total.Seconds())

		var revisions [warmupTestPartitions]uint64
		for p, key := range keyByPartition {
			update, err := cluster.client.Put(ctx, &pb.PutRequest{Key: key, Data: []byte("live delta")})
			if err != nil || update.GetStatus() != pb.PutStatus_PUT_STATUS_OK || update.GetRev() <= uint64(rowsByPartition[p]) {
				t.Fatalf("writing to Partition %d after snapshot: %v, %v", p, update, err)
			}
			revisions[p] = update.GetRev()
		}
		waitRaftScenario(t, ctx, "new writes reach every Partition in B without replaying the seed", func() bool {
			for p, key := range keyByPartition {
				for _, member := range cluster.groups[warmupTestPartitions+p].members {
					current := member.Store().Peek(key, 0)
					if current.Version.Rev != revisions[p] || string(current.Version.Data) != "live delta" {
						return false
					}
				}
			}
			return true
		})
		if network.name == "" && rows == 96 {
			cluster.checkGatewayAfterSeedStops(t, ctx, poller, revisions[partition.Of(warmupKey(0), warmupTestPartitions)])
		}
	})
}

func TestSnapshotWarmupWithIdempotencyAndReplication(t *testing.T) {
	t.Run("fixed", func(t *testing.T) { checkSnapshotWarmup(t, false) })
	t.Run("buckets", func(t *testing.T) { checkSnapshotWarmup(t, true) })
}

func checkSnapshotWarmup(t *testing.T, buckets bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const budget = 20 << 10 // Two 8 KiB keys per Partition.
	const keyTTL = 8 * time.Second
	var keys [warmupTestPartitions][]string
	for i := 0; len(keys[0]) < 3 || len(keys[1]) < 3; i++ {
		key := warmupKey(i)
		p := partition.Of(key, warmupTestPartitions)
		if len(keys[p]) < 3 {
			keys[p] = append(keys[p], key)
		}
	}
	value := bytes.Repeat([]byte("x"), warmupPayload)
	var dump bytes.Buffer
	encoder := json.NewEncoder(&dump)
	for _, partitionKeys := range keys {
		for _, key := range partitionKeys[:2] {
			if err := encoder.Encode(map[string]any{"key": key, "data": value}); err != nil {
				t.Fatal(err)
			}
		}
	}
	dir := filepath.Join(t.TempDir(), "bundle")
	manifest, _, err := warmup.BuildBundle(ctx, &dump, dir, warmupTestPartitions, store.Config{MaxBytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	cluster := newPartitionedWarmupCluster(t, ctx, budget, manifest.Generation, warmupLink{}, buckets)
	for i := range cluster.groups[:warmupTestPartitions] {
		for j := range cluster.groups[i].configs {
			cfg := &cluster.groups[i].configs[j]
			cfg.Idempotency.Enabled = true
			cfg.TTL = keyTTL
		}
	}
	cluster.startGroups(t, ctx, func(context.Context, *partitionedWarmupGroup) (string, error) {
		return filepath.Join(dir, warmup.ManifestFilename), nil
	})
	poller := cluster.openGateway(t, ctx, manifest)
	waitRaftScenario(t, ctx, "idempotency enabled in every master Partition", func() bool {
		for _, group := range cluster.groups[:warmupTestPartitions] {
			for _, member := range group.members {
				if !member.Status().IdempotencyEnabled {
					return false
				}
			}
		}
		return true
	})
	var requests [warmupTestPartitions]*pb.PutRequest
	var revisions [warmupTestPartitions]uint64
	for p, partitionKeys := range keys {
		requests[p] = &pb.PutRequest{Key: partitionKeys[2], Data: value, IdempotencyKey: new("same-id-on-each-partition")}
		created, err := cluster.client.Put(ctx, requests[p])
		if err != nil || created.GetStatus() != pb.PutStatus_PUT_STATUS_OK || created.GetRev() <= 2 {
			t.Fatalf("protected put on Partition %d: %v, %v", p, created, err)
		}
		revisions[p] = created.GetRev()
	}
	waitRaftScenario(t, ctx, "LRU eviction and protected writes on all replicas in both regions", func() bool {
		for _, g := range cluster.groups {
			oldest, next, written := keys[g.partition][0], keys[g.partition][1], keys[g.partition][2]
			for _, member := range g.members {
				s := member.Store()
				if s.Peek(oldest, 0).Status != store.GetMiss ||
					s.Peek(next, 0).Status != store.GetHit ||
					s.Peek(written, 0).Version.Rev != revisions[g.partition] {
					return false
				}
			}
		}
		return true
	})

	group := &cluster.groups[1]
	if err := group.stops[0](); err != nil {
		t.Fatal(err)
	}
	group.stops[0] = nil
	waitRaftScenario(t, ctx, "new leader for master Partition 1", func() bool {
		if err := poller.Refresh(ctx); err != nil {
			return false
		}
		route, err := poller.Router.WriteLeader(1)
		return err == nil && route.NodeID != group.configs[0].NodeID
	})
	waitRaftScenario(t, ctx, "TTL deletes the remaining seed and live write in both regions", func() bool {
		for _, g := range cluster.groups {
			for i, member := range g.members {
				if g.stops[i] != nil && member.Store().Stats().Keys != 0 {
					return false
				}
			}
		}
		return true
	})
	for p, request := range requests {
		replayed, err := cluster.client.Put(ctx, request)
		if err != nil || replayed.GetStatus() != pb.PutStatus_PUT_STATUS_OK || replayed.GetRev() != revisions[p] {
			t.Fatalf("protected replay after expiration on Partition %d: %v, %v, want revision %d", p, replayed, err, revisions[p])
		}
		got, err := cluster.client.Get(ctx, &pb.GetRequest{Key: request.Key})
		if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
			t.Fatalf("replay resurrected the expired key on Partition %d: %v, %v", p, got, err)
		}
	}
}

func TestPartitionedWarmupGateRejectsMissingOutgoingReplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const budget = 16 << 20
	bundle := filepath.Join(t.TempDir(), "bundle")
	const dump = "{\"key\":\"seed\",\"data\":\"eA==\"}\n"
	manifest, _, err := warmup.BuildBundle(ctx, strings.NewReader(dump), bundle, warmupTestPartitions, store.Config{MaxBytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	cluster := newPartitionedWarmupCluster(t, ctx, budget, manifest.Generation, warmupLink{}, false)
	broken := &cluster.groups[0]
	for i := range broken.configs {
		broken.configs[i].Replication.TargetRegions = nil
	}
	cluster.startGroups(t, ctx, func(context.Context, *partitionedWarmupGroup) (string, error) {
		return filepath.Join(bundle, warmup.ManifestFilename), nil
	})

	var view *cpconfig.Config
	brokenGroupID := broken.configs[0].GroupID
	waitRaftScenario(t, ctx, "all groups have voters, including the group missing replication", func() bool {
		for i, member := range broken.members {
			heartbeat, ok, err := cluster.store.Heartbeat(ctx, broken.configs[i].NodeID)
			if err != nil || !ok || len(heartbeat.Partitions) != 1 || heartbeat.Partitions[0].AppliedIndex < member.Status().AppliedIndex {
				return false
			}
		}
		result, err := cluster.cp.GetConfig(ctx, &cpb.GetConfigRequest{NodeId: "partitioned-warmup-gate", Kind: cpb.AgentKind_AGENT_KIND_GATEWAY})
		if err != nil {
			return false
		}
		cfg, err := cpconfig.FromProto(result.GetConfig())
		if err != nil {
			return false
		}
		for _, assignment := range cfg.Partitions {
			if assignment.GroupID != brokenGroupID && len(assignment.ReadyReplicaNodeIDs) != warmupTestReplicas {
				return false
			}
		}
		view = cfg
		return true
	})
	if err := checkWarmupView(view, manifest.Generation, manifest.PartitionCount, warmupTestReplicas); err == nil {
		t.Fatal("Gateway opened with outgoing replication disabled for one master Partition")
	}
}

// One modeled regional link is split across the concurrent per-partition
// streams. Requests for the small manifest pay RTT but negligible byte time.
func servePartitionedWarmupBundle(dir string, link warmupLink) *httptest.Server {
	objectLink := link
	objectLink.mbps /= warmupTestPartitions
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		name := filepath.Base(req.URL.Path)
		file, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			http.NotFound(w, req)
			return
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil || !info.Mode().IsRegular() {
			http.NotFound(w, req)
			return
		}
		if err := waitWarmupNetwork(req.Context(), link.rtt); err != nil {
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
		body := &warmupPacedBody{source: file, ctx: req.Context(), link: objectLink, start: time.Now()}
		_, _ = io.Copy(w, body)
	}))
}

type partitionedWarmupCluster struct {
	groups     [2 * warmupTestPartitions]partitionedWarmupGroup
	cp         cpb.ControlPlaneAPIClient
	store      *statestore.MemoryStore
	client     pb.CacheGatewayClient
	logger     *slog.Logger
	generation string
}

type partitionedWarmupGroup struct {
	region    int
	partition uint32
	configs   [warmupTestReplicas]node.Config
	members   [warmupTestReplicas]*node.Node
	stops     [warmupTestReplicas]func() error
}

type partitionedWarmupStages struct {
	fetch, restore, firstVoter, followers time.Duration
	ready                                 time.Time
}

func newPartitionedWarmupCluster(t *testing.T, ctx context.Context, budget int64, generation string, outbox warmupLink, buckets bool) *partitionedWarmupCluster {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	memory := statestore.NewMemory()
	cpListener := raftTestListener(t)
	cpServer := grpc.NewServer()
	config := &cpconfig.Config{Revision: 1, PartitionCount: warmupTestPartitions,
		Regions: []cpconfig.Region{{ID: "a", Role: cpconfig.RegionRoleMaster}, {ID: "b", Role: cpconfig.RegionRoleSlave}}}
	cluster := &partitionedWarmupCluster{generation: generation, logger: logger, cp: cpb.NewControlPlaneAPIClient(raftTestClient(t, cpListener)), store: memory}
	groupIDFor := func(region string, part uint32) string {
		if generation == "" {
			return fmt.Sprintf("batch-test/%s/%d", region, part)
		}
		return warmup.GroupID(generation, region, part)
	}
	for r, region := range []string{"a", "b"} {
		for part := range uint32(warmupTestPartitions) {
			group := &cluster.groups[r*warmupTestPartitions+int(part)]
			group.region, group.partition = r, part
			groupID := groupIDFor(region, part)
			assignment := cpconfig.PartitionAssignment{Region: region, PartitionID: part, GroupID: groupID}
			var peers []node.Peer
			var clients, rafts []net.Listener
			for i := range warmupTestReplicas {
				client, raft := raftTestListener(t), raftTestListener(t)
				peer := node.Peer{ID: uint64(i + 1), NodeID: fmt.Sprintf("%s-p%d-%d", region, part, i+1),
					ClientAddr: client.Addr().String(), RaftURL: "http://" + raft.Addr().String() + "/raft"}
				if r == 1 && outbox.rtt > 0 {
					proxy := raftTestListener(t)
					server := serveWarmupReplicationLink(proxy, raftTestClient(t, client), outbox)
					t.Cleanup(server.Stop)
					peer.ClientAddr = proxy.Addr().String()
				}
				clients, rafts, peers = append(clients, client), append(rafts, raft), append(peers, peer)
				config.Nodes = append(config.Nodes, cpconfig.Node{ID: peer.NodeID, Region: region, Address: peer.ClientAddr})
				assignment.ReplicaNodeIDs = append(assignment.ReplicaNodeIDs, peer.NodeID)
			}
			assignment.LeaderNodeID = peers[0].NodeID
			config.Partitions = append(config.Partitions, assignment)
			for i, peer := range peers {
				initial := peers
				if i == 0 {
					initial = peers[:1]
				}
				group.configs[i] = node.Config{Region: region, ShardID: part, GroupID: groupID, NodeID: peer.NodeID, PeerID: peer.ID, Peers: initial, Join: i > 0,
					GRPCListener: clients[i], RaftListener: rafts[i], CPAddr: cpListener.Addr().String(), Store: store.Config{MaxBytes: budget},
					ConfigPullInterval: 25 * time.Millisecond, HeartbeatInterval: 25 * time.Millisecond, TickInterval: 20 * time.Millisecond,
					ElectionTicks: 20, SnapshotEntries: 16384, RequestTimeout: 20 * time.Second,
					SnapshotSendTimeout: 15 * time.Second, Logger: logger}
				rc := &group.configs[i].Replication
				if r == 0 {
					*rc = replication.Config{TargetRegions: []string{"b"}, OutboxLimit: 128}
				} else {
					*rc = replication.Config{SourceRegion: "a", SourceGroupID: groupIDFor("a", part)}
				}
			}
		}
	}
	if buckets {
		config.BucketCount = partition.DefaultCount
		for i := range cluster.groups {
			for j := range cluster.groups[i].configs {
				cfg := &cluster.groups[i].configs[j]
				cfg.BucketRouting, cfg.InitialShards = true, warmupTestPartitions
			}
		}
	}
	if err := memory.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	api := cpapi.New(memory, cpapi.WithLogger(logger))
	cpb.RegisterControlPlaneAPIServer(cpServer, api)
	if err := api.RegisterShards(ctx, cpServer); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(api.Close)
	go cpServer.Serve(cpListener)
	t.Cleanup(cpServer.Stop)
	t.Cleanup(func() {
		for _, g := range cluster.groups {
			for _, stop := range g.stops {
				if stop != nil {
					if err := stop(); err != nil {
						t.Errorf("stop Storage Node: %v", err)
					}
				}
			}
		}
	})
	return cluster
}

func (c *partitionedWarmupCluster) startGroups(t *testing.T, ctx context.Context, fetch func(context.Context, *partitionedWarmupGroup) (string, error)) []partitionedWarmupStages {
	t.Helper()
	stages := make([]partitionedWarmupStages, len(c.groups))
	results := make([]error, len(c.groups))
	groupCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	for i := range c.groups {
		wg.Go(func() {
			stages[i], results[i] = c.groups[i].start(ctx, groupCtx, fetch, c.generation)
			if results[i] != nil {
				cancel()
			}
		})
	}
	wg.Wait()
	for i, err := range results {
		if err != nil {
			t.Errorf("start group %s: %v", c.groups[i].configs[0].GroupID, err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	return stages
}

func (g *partitionedWarmupGroup) start(nodeCtx, operationCtx context.Context, fetch func(context.Context, *partitionedWarmupGroup) (string, error), generation string) (partitionedWarmupStages, error) {
	var stage partitionedWarmupStages
	start := time.Now()
	cfg := g.configs[0]
	if fetch != nil {
		manifestPath, err := fetch(operationCtx, g)
		if err != nil {
			return stage, fmt.Errorf("fetch seed: %w", err)
		}
		cfg.BootstrapManifest, cfg.BootstrapGeneration = manifestPath, generation
	}
	fetched := time.Now()
	stage.fetch = fetched.Sub(start)
	seed, err := node.New(cfg)
	if err != nil {
		return stage, fmt.Errorf("restore seed: %w", err)
	}
	restored := time.Now()
	stage.restore = restored.Sub(fetched)
	g.run(nodeCtx, 0, seed)
	if err := pollPartitionedWarmup(operationCtx, func() bool {
		state := seed.Status()
		return state.Ready && state.Role == "StateLeader" && (fetch == nil || state.SnapshotIndex > 0)
	}); err != nil {
		return stage, fmt.Errorf("wait for initial voter: %w", err)
	}
	seedReady := time.Now()
	stage.firstVoter = seedReady.Sub(restored)
	for i := 1; i < warmupTestReplicas; i++ {
		cfg := g.configs[i]
		member, err := node.New(cfg)
		if err != nil {
			return stage, fmt.Errorf("create learner: %w", err)
		}
		g.run(nodeCtx, i, member)
		if err := pollPartitionedWarmup(operationCtx, func() bool { return member.Status().Running }); err != nil {
			return stage, fmt.Errorf("start learner: %w", err)
		}
		peer := cfg.Peers[i]
		added, err := seed.AddLearner(operationCtx, fmt.Sprintf("warmup-add-%d", i), shardraft.Peer{
			ID: peer.ID, NodeID: peer.NodeID, Address: peer.ClientAddr, RaftAddress: peer.RaftURL,
		})
		if err != nil {
			return stage, fmt.Errorf("add learner: %w", err)
		}
		if err := pollPartitionedWarmup(operationCtx, func() bool {
			follower := member.Status()
			return follower.AppliedIndex >= added.ChangeIndex && (fetch == nil || follower.SnapshotIndex > 0)
		}); err != nil {
			return stage, fmt.Errorf("learner catch-up: %w", err)
		}
		var promoteErr error
		if err := pollPartitionedWarmup(operationCtx, func() bool {
			_, promoteErr = seed.PromoteLearner(operationCtx, fmt.Sprintf("warmup-promote-%d", i), peer.ID)
			return status.Code(promoteErr) != codes.FailedPrecondition
		}); err != nil {
			return stage, fmt.Errorf("waiting for learner acknowledgement: %w", err)
		}
		if promoteErr != nil {
			return stage, fmt.Errorf("promote learner: %w", promoteErr)
		}
	}
	if err := pollPartitionedWarmup(operationCtx, func() bool {
		for _, member := range g.members {
			if state := member.Status(); !state.Ready || state.IsLearner || !state.Member {
				return false
			}
		}
		return true
	}); err != nil {
		return stage, fmt.Errorf("wait for all voters: %w", err)
	}
	stage.ready = time.Now()
	stage.followers = stage.ready.Sub(seedReady)
	return stage, nil
}

func (g *partitionedWarmupGroup) run(ctx context.Context, i int, member *node.Node) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- member.Run(ctx) }()
	g.members[i] = member
	g.stops[i] = func() error {
		cancel()
		return <-done
	}
}

func pollPartitionedWarmup(ctx context.Context, check func() bool) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

func (c *partitionedWarmupCluster) openGateway(t *testing.T, ctx context.Context, manifest warmup.Manifest) *gateway.Poller {
	t.Helper()
	router := testRouter(t, "a")
	poller := gateway.NewPoller(c.cp, router, "partitioned-warmup")
	poller.Logger, poller.RPCTimeout = c.logger, 300*time.Millisecond
	poller.Interval = 25 * time.Millisecond
	if manifest.Generation == "" {
		waitRaftScenario(t, ctx, "A write routes", func() bool {
			if err := poller.Refresh(ctx); err != nil {
				return false
			}
			for part := range uint32(warmupTestPartitions) {
				if _, err := router.WriteLeader(part); err != nil {
					return false
				}
			}
			return true
		})
	}
	listener, err := openClientListener(ctx, "127.0.0.1:0", poller, manifest, warmupTestReplicas)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	_, stopGateway := serveGateway(listener, poller, cpmetrics.NewRegistry(), c.logger, false, 0)
	t.Cleanup(stopGateway)
	c.client = pb.NewCacheGatewayClient(raftTestClient(t, listener))
	return poller
}

func (c *partitionedWarmupCluster) checkGatewayAfterSeedStops(t *testing.T, ctx context.Context, poller *gateway.Poller, revision uint64) {
	t.Helper()
	key := warmupKey(0)
	part := partition.Of(key, warmupTestPartitions)
	group := &c.groups[part]
	seed := group.configs[0].NodeID
	if err := group.stops[0](); err != nil {
		t.Fatal(err)
	}
	group.stops[0] = nil
	waitRaftScenario(t, ctx, "existing Gateway survives an election with two remaining voters", func() bool {
		if err := poller.Refresh(ctx); err != nil {
			return false
		}
		route, err := poller.Router.WriteLeader(part)
		if err != nil || route.NodeID == seed {
			return false
		}
		get, err := c.client.Get(ctx, &pb.GetRequest{Key: key})
		return err == nil && get.GetRev() == revision && string(get.GetData()) == "live delta"
	})
}

// Keep one partition of B offline until the other three groups are warm.
func (c *partitionedWarmupCluster) checkGateWithMissingPartition(ctx context.Context) error {
	var view *cpconfig.Config
	if err := pollPartitionedWarmup(ctx, func() bool {
		result, err := c.cp.GetConfig(ctx, &cpb.GetConfigRequest{NodeId: "partitioned-warmup-gate", Kind: cpb.AgentKind_AGENT_KIND_GATEWAY})
		if err != nil {
			return false
		}
		cfg, err := cpconfig.FromProto(result.GetConfig())
		if err != nil {
			return false
		}
		for _, assignment := range cfg.Partitions {
			if assignment.Region == "b" && assignment.PartitionID == 1 {
				continue
			}
			if !assignment.Ready || len(assignment.ReadyReplicaNodeIDs) != warmupTestReplicas {
				return false
			}
		}
		view = cfg
		return true
	}); err != nil {
		return fmt.Errorf("wait for three warmed groups: %w", err)
	}
	if err := checkWarmupView(view, c.generation, warmupTestPartitions, warmupTestReplicas); err == nil {
		return fmt.Errorf("gateway opened before the last partition in B started")
	}
	return nil
}

func (c *partitionedWarmupCluster) leaderRows(region int) int {
	rows := 0
	for i := range warmupTestPartitions {
		for _, m := range c.groups[region*warmupTestPartitions+i].members {
			if m.Status().Role == "StateLeader" {
				rows += m.Store().Stats().Keys
				break
			}
		}
	}
	return rows
}

func (c *partitionedWarmupCluster) regionLoaded(region int, rows [warmupTestPartitions]int) bool {
	for i := range warmupTestPartitions {
		for _, member := range c.groups[region*warmupTestPartitions+i].members {
			if member.Store().Stats().Keys != rows[i] {
				return false
			}
		}
	}
	return true
}

func (c *partitionedWarmupCluster) checkValues(t *testing.T, rows int, rowsByPartition [warmupTestPartitions]int) {
	t.Helper()
	want := bytes.Repeat([]byte{0x9b}, warmupPayload)
	for r := range 2 {
		if !c.regionLoaded(r, rowsByPartition) {
			t.Fatalf("region %d has incomplete data", r)
		}
		for i := range rows {
			key := warmupKey(i)
			want[0] = byte(i % 251)
			group := &c.groups[r*warmupTestPartitions+int(partition.Of(key, warmupTestPartitions))]
			for _, member := range group.members {
				value := member.Store().Peek(key, 0)
				if value.Status != store.GetHit || !bytes.Equal(value.Version.Data, want) {
					t.Fatalf("incorrect row %d at region %d partition %d", i+1, r, group.partition)
				}
			}
		}
	}
}
