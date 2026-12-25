package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	cp "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/statestore"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const shardingSnapshotEntries = 64

// Real CP, two public Gateways and four three-voter groups, each replica
// with its own gRPC and HTTP Raft listeners.
func startShardingCluster(t *testing.T, ctx context.Context, master, secondary store.Config, poll time.Duration, prepared uint32, protected bool, mode shardraft.ReadMode, bidi bool, cpOptions ...grpc.ServerOption) (*grpc.ClientConn, *grpc.ClientConn, []*node.Node, string) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cpLis := raftTestListener(t)
	cfg := &cpconfig.Config{Revision: 1, PartitionCount: prepared, BucketCount: partition.DefaultCount, Regions: []cpconfig.Region{{ID: "a", Role: cpconfig.RegionRoleMaster}, {ID: "b", Role: cpconfig.RegionRoleSlave}}}
	var nodes []*node.Node
	for shard := range uint32(2) {
		for _, region := range cfg.Regions {
			group := fmt.Sprintf("%s%d", region.ID, shard)
			a := cpconfig.PartitionAssignment{PartitionID: shard, Region: region.ID, GroupID: group}
			var peers []node.Peer
			var rpc, raft []net.Listener
			for i := range 3 {
				addr, r := raftTestListener(t), raftTestListener(t)
				rpc = append(rpc, addr)
				raft = append(raft, r)
				id := fmt.Sprintf("%s-%d", group, i)
				peer := node.Peer{ID: uint64(i + 1), NodeID: id, ClientAddr: addr.Addr().String(), RaftURL: "http://" + r.Addr().String() + "/raft"}
				peers = append(peers, peer)
				if shard < prepared {
					cfg.Nodes = append(cfg.Nodes, cpconfig.Node{ID: id, Region: region.ID, Address: peer.ClientAddr, RaftAddress: peer.RaftURL})
				}
				a.ReplicaNodeIDs = append(a.ReplicaNodeIDs, id)
			}
			a.LeaderNodeID = peers[0].NodeID
			if shard < prepared {
				cfg.Partitions = append(cfg.Partitions, a)
			}
			rc := replication.Config{TargetRegions: []string{"b"}}
			storage := master
			if region.ID == "b" {
				storage = secondary
				rc = replication.Config{SourceRegion: "a", SourceGroupID: fmt.Sprintf("a%d", shard)}
			}
			for i, p := range peers {
				n, err := node.New(node.Config{BucketRouting: true, ReadMode: mode, Bidi: bidi, Idempotency: node.IdempotencyConfig{Enabled: region.ID == "a" && protected}, NodeID: p.NodeID, Region: region.ID, GroupID: group, ShardID: shard, PeerID: p.ID, Peers: peers,
					GRPCListener: rpc[i], RaftListener: raft[i], CPAddr: cpLis.Addr().String(), HeartbeatInterval: 100 * time.Millisecond,
					ConfigPullInterval: poll, TickInterval: 30 * time.Millisecond, ElectionTicks: 20, Replication: rc, Store: storage, SnapshotEntries: shardingSnapshotEntries, Logger: log})
				if err != nil {
					t.Fatal(err)
				}
				nodes = append(nodes, n)
			}
		}
	}
	catalog := statestore.NewMemory()
	if err := catalog.ApplyConfig(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(cpOptions...)
	api := cpapi.New(catalog, cpapi.WithLogger(log))
	cp.RegisterControlPlaneAPIServer(server, api)
	if err := api.RegisterShards(ctx, server); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(api.Close)
	go server.Serve(cpLis)
	t.Cleanup(server.Stop)
	for _, n := range nodes {
		runShardingNode(t, ctx, n)
	}
	cpConn := raftTestClient(t, cpLis)
	connect := func(region string) *grpc.ClientConn {
		router := testRouter(t, region)
		poller := gateway.NewPoller(cp.NewControlPlaneAPIClient(cpConn), router, "gw-"+region)
		poller.Admin = spb.NewShardAdminClient(cpConn)
		poller.Logger = log
		poller.Interval = poll
		waitRaftScenario(t, ctx, "all shard leaders", func() bool {
			if poller.Refresh(ctx) != nil {
				return false
			}
			routes := router.Routes()
			// AddShard also needs the prepared groups, which own no buckets yet
			// and therefore do not contribute to MissingReads or MissingWrites.
			return len(routes.ReadRoutes) == int(cfg.PartitionCount) && len(routes.WriteRoutes) == int(cfg.PartitionCount)
		})
		go poller.Run(ctx)
		lis := raftTestListener(t)
		_, stop := serveGateway(lis, poller, cpmetrics.NewRegistry(), log, bidi, 0)
		t.Cleanup(stop)
		return raftTestClient(t, lis)
	}
	return connect("a"), connect("b"), nodes, cpLis.Addr().String()
}

func runShardingNode(t *testing.T, ctx context.Context, n *node.Node) {
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	t.Cleanup(func() {
		n.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

func TestGatewayReplicatesEvictionAcrossBuckets(t *testing.T) {
	t.Run("unary", func(t *testing.T) { testGatewayEviction(t, false) })
	t.Run("bidi", func(t *testing.T) { testGatewayEviction(t, true) })
}

func testGatewayEviction(t *testing.T, bidi bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := store.Config{MaxBytes: 12 << 10}
	ca, cb, _, _ := startShardingCluster(t, ctx, cfg, cfg, time.Minute, 2, false, shardraft.Linearizable, bidi)
	a, b := pb.NewCacheGatewayClient(ca), pb.NewCacheGatewayClient(cb)
	// After the seed in bucket 91, the sender visits bucket 25 first. Its
	// value fits next to the seed, but not next to the intermediate update.
	seed, err := a.Put(ctx, &pb.PutRequest{Key: "a", Data: make([]byte, 1024)})
	if err != nil || seed.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(seed, err)
	}
	waitRaftScenario(t, ctx, "seed in B", func() bool {
		got, err := b.Get(ctx, &pb.GetRequest{Key: "a"})
		return err == nil && got.Rev == seed.Rev
	})
	batch, err := a.BatchPut(ctx, &pb.BatchPutRequest{Items: []*pb.PutRequest{
		{Key: "a", Data: make([]byte, 8192)},
		{Key: "abc", Data: make([]byte, 8192)},
	}})
	if err != nil || len(batch.GetItems()) != 2 || batch.Items[0].Status != pb.PutStatus_PUT_STATUS_OK || batch.Items[1].Status != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(batch, err)
	}
	for _, client := range []pb.CacheGatewayClient{a, b} {
		waitRaftScenario(t, ctx, "eviction and replacement", func() bool {
			old, err := client.Get(ctx, &pb.GetRequest{Key: "a"})
			if err != nil || old.Status != pb.GetStatus_GET_STATUS_MISS {
				return false
			}
			got, err := client.Get(ctx, &pb.GetRequest{Key: "abc"})
			return err == nil && got.Rev == batch.Items[1].Rev
		})
	}
}

func keyIn(id uint32) string {
	for i := 0; ; i++ {
		key := fmt.Sprintf("user/%d", i)
		if partition.Of(key, partition.DefaultCount) == id {
			return key
		}
	}
}

func TestGatewayBucketGetWithoutQuorum(t *testing.T) {
	for name, mode := range map[string]shardraft.ReadMode{"default": 0, "leader-local": shardraft.LeaderLocal} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			ca, _, nodes, _ := startShardingCluster(t, ctx, store.Config{}, store.Config{}, time.Minute, 2, false, mode, true)
			client := pb.NewCacheGatewayClient(ca)
			key := keyIn(0)
			seed, err := client.Put(ctx, &pb.PutRequest{Key: key, Data: []byte("value")})
			if err != nil || seed.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
				t.Fatal(seed, err)
			}
			var leader *node.Node
			for _, n := range nodes {
				if s := n.Status(); s.GroupID == "a0" {
					if s.Role == "StateLeader" {
						leader = n
					} else {
						n.Close()
					}
				}
			}
			read, stop := context.WithTimeout(ctx, 150*time.Millisecond)
			defer stop()
			got, err := client.Get(read, &pb.GetRequest{Key: key})
			if leader == nil || leader.Status().Role != "StateLeader" {
				t.Fatal("lost leader during isolated read")
			}
			if mode == shardraft.Linearizable {
				if status.Code(err) != codes.DeadlineExceeded {
					t.Fatalf("default GET without quorum: %v, %v", got, err)
				}
			} else if err != nil || got.GetRev() != seed.Rev || string(got.GetData()) != "value" {
				t.Fatalf("leader-local GET without quorum: %v, %v", got, err)
			}
		})
	}
}

func TestGatewayReportsPartialBatchDuringCutover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := store.Config{MaxBytes: 12 << 10}
	ca, _, nodes, _ := startShardingCluster(t, ctx, cfg, cfg, time.Minute, 2, false, shardraft.Linearizable, false)
	client := pb.NewCacheGatewayClient(ca)
	seed, err := client.Put(ctx, &pb.PutRequest{Key: keyIn(0), Data: make([]byte, 8192)})
	if err != nil || seed.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(seed, err)
	}

	// Hold the source at SEAL without racing the controller's cutover timer.
	var source spb.BucketTransferClient
	for _, n := range nodes {
		if s := n.Status(); s.GroupID == "a0" && s.Role == "StateLeader" {
			conn, err := grpc.NewClient(n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			source = spb.NewBucketTransferClient(conn)
			break
		}
	}
	if source == nil {
		t.Fatal("no leader in a0")
	}
	tr := &spb.Transfer{Id: 1, Bucket: 0,
		From: &spb.Route{GroupId: "a0", ShardId: "0", Epoch: 1},
		To:   &spb.Route{GroupId: "a1", ShardId: "1", Epoch: 2}}
	step := func(s spb.Control_Step) {
		t.Helper()
		if _, err := source.Apply(ctx, &spb.Control{Step: s, Transfer: tr}); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	step(spb.Control_BEGIN)
	step(spb.Control_SEAL)

	// All direct keys are open. Only the large Put needs to evict bucket 0's key.
	items := []*pb.PutRequest{
		{Key: keyIn(90), Data: []byte("first")},
		{Key: keyIn(90), ExpectedRev: &seed.Rev}, // conflict with both a miss and the first Put
		{Key: keyIn(91), Data: make([]byte, 8192)},
	}
	_, err = client.BatchPut(ctx, &pb.BatchPutRequest{Items: items[1:]})
	if s := status.Convert(err); s.Code() != codes.FailedPrecondition || s.Message() != "BUCKET_SWITCHING" {
		t.Fatalf("no successful writes: %v", err)
	}
	_, err = client.BatchPut(ctx, &pb.BatchPutRequest{Items: items})
	s := status.Convert(err)
	if s.Code() != codes.FailedPrecondition || len(s.Details()) != 1 {
		t.Fatalf("expected partial batch details: %v", err)
	}
	info, ok := s.Details()[0].(*errdetails.ErrorInfo)
	if !ok || info.Domain != "oracache.shardraft" || info.Reason != "BATCH_PARTIALLY_APPLIED" ||
		info.Metadata["failed_index"] != "2" || info.Metadata["applied_count"] != "1" || info.Metadata["cause"] != "BUCKET_SWITCHING" {
		t.Fatalf("partial batch: %v", s.Details())
	}

	step(spb.Control_RESUME)
	out, err := client.BatchPut(ctx, &pb.BatchPutRequest{Items: items[2:]})
	if err != nil || len(out.GetItems()) != 1 || out.Items[0].Rev != seed.Rev+2 {
		t.Fatalf("retry suffix: %v %v", out, err)
	}
	first, err := client.Get(ctx, &pb.GetRequest{Key: items[0].Key})
	if err != nil || first.GetRev() != seed.Rev+1 {
		t.Fatalf("first write: %v %v", first, err)
	}
}

func TestGatewayRejectsIncompatibleRegionalStores(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ca, cb, _, _ := startShardingCluster(t, ctx, store.Config{MaxBytes: 24 << 10}, store.Config{MaxBytes: 12 << 10}, time.Minute, 2, false, shardraft.Linearizable, false)
	admin := spb.NewShardAdminClient(cb)
	_, err := admin.AddShard(ctx, &spb.AddShardRequest{ShardId: "1", RaftGroupIdsByRegion: map[string]string{"a": "a1", "b": "b1"}})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "incompatible Store limits") {
		t.Fatalf("add with a smaller secondary: %v", err)
	}
	top, err := spb.NewShardAdminClient(ca).GetConfig(ctx, &spb.GetConfigRequest{})
	if err != nil || top.Revision != 1 || len(top.LastOperationByShard) != 0 {
		t.Fatalf("refusal changed the map or allocated an operation: %v %v", top, err)
	}
}

func TestRemoveShardThroughGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	cfg := store.Config{MaxBytes: 12 << 10}
	ca, cb, nodes, cpAddr := startShardingCluster(t, ctx, cfg, cfg, 200*time.Millisecond, 2, false, shardraft.Linearizable, false)
	a, b := pb.NewCacheGatewayClient(ca), pb.NewCacheGatewayClient(cb)
	admin, observer := spb.NewShardAdminClient(cb), spb.NewShardAdminClient(ca)
	finish := func(op *spb.Operation, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		waitRaftScenario(t, ctx, op.Action+" shard "+op.ShardId, func() bool {
			p, err := observer.GetOperation(ctx, &spb.GetOperationRequest{OperationId: op.Id})
			if err != nil || p.Status == "BLOCKED" {
				t.Fatalf("operation: %v %v", p, err)
			}
			return p.Status == "DONE"
		})
	}
	list, err := admin.GetCandidates(ctx, &spb.GetCandidatesRequest{})
	if err != nil || len(list.Candidates) != 1 || list.Candidates[0].ShardId != "1" || list.NextShardId != "2" {
		t.Fatalf("prepared shard: %v %v", list, err)
	}
	finish(admin.AddShard(ctx, &spb.AddShardRequest{ShardId: "1"}))
	// Each shard fits one value. Draining the bootstrap shard (bucket 91)
	// must evict the resident key in bucket 25 on both sides.
	var rev uint64
	for _, key := range []string{"abc", "a"} {
		w, err := a.Put(ctx, &pb.PutRequest{Key: key, Data: make([]byte, 8192)})
		if err != nil || w.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %s: %v %v", key, w, err)
		}
		rev = w.Rev
		waitRaftScenario(t, ctx, "replication of "+key, func() bool {
			got, err := b.Get(ctx, &pb.GetRequest{Key: key})
			return err == nil && got.Rev == w.Rev
		})
	}
	// The catalog and the bucket map stay unchanged. Only the new voters
	// can accept the eviction needed for the final import into b1.
	replaceSecondaryVoters(t, ctx, nodes, cpAddr)
	waitRaftScenario(t, ctx, "new b1 leader serving the resident key", func() bool {
		got, err := b.Get(ctx, &pb.GetRequest{Key: "abc"})
		return err == nil && len(got.Data) == 8192 && strings.HasPrefix(got.GetServedBy().GetInstance(), "new-")
	})
	op, err := admin.RemoveShard(ctx, &spb.RemoveShardRequest{ShardId: "0"})
	finish(op, err)
	top, err := observer.GetConfig(ctx, &spb.GetConfigRequest{})
	if err != nil || op.Action != "REMOVE" || top.LastOperationByShard["0"] != op.Id {
		t.Fatalf("removal: %v %v", op, err)
	}
	for region, current := range top.Current {
		for i, route := range current.Buckets {
			if route.GroupId != region+"1" || top.Target[i] != "1" {
				t.Fatalf("unexpected owner of %s/%d: %v", region, i, route)
			}
		}
	}
	waitRaftScenario(t, ctx, "cleanup and replicated eviction", func() bool {
		for _, n := range nodes {
			if n.Status().ShardID == 0 && n.Store().Stats().Keys != 0 {
				return false
			}
		}
		for _, client := range []pb.CacheGatewayClient{a, b} {
			gone, err := client.Get(ctx, &pb.GetRequest{Key: "abc"})
			if err != nil || gone.Status != pb.GetStatus_GET_STATUS_MISS {
				return false
			}
			got, err := client.Get(ctx, &pb.GetRequest{Key: "a"})
			if err != nil || got.Rev != rev || len(got.Data) != 8192 {
				return false
			}
		}
		return true
	})
	w, err := b.Put(ctx, &pb.PutRequest{Key: "a", Data: []byte("updated"), ExpectedRev: &rev})
	if err != nil || w.GetStatus() != pb.PutStatus_PUT_STATUS_OK || !strings.HasPrefix(w.ServedBy.Instance, "a1-") {
		t.Fatalf("conditional write after removal: %v %v", w, err)
	}
	waitRaftScenario(t, ctx, "replication to the new voters after removal", func() bool {
		got, err := b.Get(ctx, &pb.GetRequest{Key: "a"})
		return err == nil && got.Rev == w.Rev && string(got.Data) == "updated"
	})
	if _, err := admin.AddShard(ctx, &spb.AddShardRequest{ShardId: "0"}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("bootstrap shard ID reused: %v", err)
	}
	if list, err := admin.GetCandidates(ctx, &spb.GetCandidatesRequest{}); err != nil || len(list.Candidates) != 0 {
		t.Fatalf("listed active or retired shard: %v %v", list, err)
	}
	// DONE alone does not guarantee that the merged group can take a snapshot.
	// Advance the log without shrinking the Store or changing its contents.
	var afterRemoval uint64
	for _, n := range nodes {
		if s := n.Status(); s.GroupID == "a1" {
			afterRemoval = max(afterRemoval, s.AppliedIndex)
		}
	}
	for range shardingSnapshotEntries {
		if _, err := a.Delete(ctx, &pb.DeleteRequest{Key: "absent"}); err != nil {
			t.Fatal(err)
		}
	}
	waitRaftScenario(t, ctx, "snapshot after removal on every a1 voter", func() bool {
		for _, n := range nodes {
			if s := n.Status(); s.GroupID == "a1" && (!s.Running || s.SnapshotIndex <= afterRemoval) {
				return false
			}
		}
		return true
	})
}

// Replace both followers and stop the old leader. This forces an election
// outside the bootstrap address list while retaining quorum and all data.
func replaceSecondaryVoters(t *testing.T, ctx context.Context, nodes []*node.Node, cpAddr string) {
	t.Helper()
	var leader *node.Node
	var followers []*node.Node
	for _, n := range nodes {
		if s := n.Status(); s.GroupID == "b1" {
			if s.Role == "StateLeader" {
				leader = n
			} else {
				followers = append(followers, n)
			}
		}
	}
	if leader == nil || len(followers) != 2 {
		t.Fatal("expected a leader and two followers in b1")
	}
	for i, old := range followers {
		rpc, raft := raftTestListener(t), raftTestListener(t)
		id := uint64(4 + i)
		p := node.Peer{ID: id, NodeID: fmt.Sprintf("new-%d", id), ClientAddr: rpc.Addr().String(), RaftURL: "http://" + raft.Addr().String() + "/raft"}
		peers := []node.Peer{p}
		for _, m := range leader.Membership().Members {
			peers = append(peers, node.Peer{ID: m.ID, NodeID: m.NodeID, ClientAddr: m.Address, RaftURL: m.RaftAddress})
		}
		n, err := node.New(node.Config{BucketRouting: true, NodeID: p.NodeID, Region: "b", GroupID: "b1", ShardID: 1, PeerID: id, Peers: peers, Join: true,
			GRPCListener: rpc, RaftListener: raft, CPAddr: cpAddr, HeartbeatInterval: 100 * time.Millisecond,
			ConfigPullInterval: 200 * time.Millisecond, TickInterval: 30 * time.Millisecond, ElectionTicks: 20,
			Replication: replication.Config{SourceRegion: "a", SourceGroupID: "a1"}, Store: leader.Store().Config(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
		if err != nil {
			t.Fatal(err)
		}
		runShardingNode(t, ctx, n)
		waitRaftScenario(t, ctx, "joining process", func() bool { return n.Status().Running })
		_, err = leader.AddLearner(ctx, "join-"+p.NodeID, shardraft.Peer{ID: id, NodeID: p.NodeID, Address: p.ClientAddr, RaftAddress: p.RaftURL})
		if err != nil {
			t.Fatal(err)
		}
		waitRaftScenario(t, ctx, "replace "+p.NodeID, func() bool {
			_, err := leader.Replace(ctx, "replace-"+p.NodeID, old.Status().PeerID, id)
			return err == nil
		})
		waitRaftScenario(t, ctx, "voter ready", func() bool { return n.Status().Ready && !n.Membership().Joint })
		old.Close()
	}
	leader.Close()
}

func TestOnlineShardingThroughGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	// A1 has a healthy Raft leader but cannot serve cache RPCs until its
	// first post-admission config pull. Keep its heartbeats working.
	release := make(chan struct{})
	staleLeader := make(chan cp.ControlPlaneAPIServer)
	delayConfig := grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if q, ok := req.(*cp.GetConfigRequest); ok && q.KnownRevision == 1 && strings.HasPrefix(q.NodeId, "a1-") {
			select {
			case <-release:
			default:
				return nil, status.Error(codes.Unavailable, "delayed catalog")
			}
		}
		resp, err := handler(ctx, req)
		if h, ok := req.(*cp.HeartbeatRequest); ok && err == nil && h.ConfigRevision == 1 && strings.HasPrefix(h.NodeId, "a1-") &&
			len(h.Partitions) == 1 && h.Partitions[0].Ready && h.Partitions[0].Role == cp.RaftRole_RAFT_ROLE_LEADER {
			select {
			case staleLeader <- info.Server.(cp.ControlPlaneAPIServer):
			default:
			}
		}
		return resp, err
	})
	// A stale owner rejection has to trigger an immediate pull.
	// CP starts with just shard 0. Both groups of shard 1 must be
	// discovered via heartbeats without restarting any client or CP.
	ca, cb, nodes, _ := startShardingCluster(t, ctx, store.Config{}, store.Config{}, time.Minute, 1, true, shardraft.Linearizable, false, delayConfig)
	a, b := pb.NewCacheGatewayClient(ca), pb.NewCacheGatewayClient(cb)
	admin := spb.NewShardAdminClient(cb)
	key, keep, removed := keyIn(0), keyIn(90), keyIn(63)
	put := func(key, value string, rev *uint64) *pb.PutResponse {
		out, err := b.Put(ctx, &pb.PutRequest{Key: key, Data: []byte(value), ExpectedRev: rev})
		if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %s: %v %v", key, out, err)
		}
		return out
	}
	waitRaftScenario(t, ctx, "idempotency enabled on master groups", func() bool {
		for _, n := range nodes {
			if s := n.Status(); strings.HasPrefix(s.GroupID, "a") && !s.IdempotencyEnabled {
				return false
			}
		}
		return true
	})
	seed := &pb.PutRequest{Key: key, Data: []byte("seed"), IdempotencyKey: new("seed-before-add")}
	first, err := b.Put(ctx, seed)
	if err != nil || first.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(first, err)
	}
	put(keep, "retained", nil)
	put(removed, "delete", nil)
	waitRaftScenario(t, ctx, "initial replication", func() bool {
		v, err := b.Get(ctx, &pb.GetRequest{Key: removed})
		return err == nil && string(v.Data) == "delete"
	})
	if _, err := admin.AddShard(ctx, &spb.AddShardRequest{ShardId: "1", RaftGroupIdsByRegion: map[string]string{"a": "a1"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("incomplete catalog: %v", err)
	}
	req := &spb.AddShardRequest{ShardId: "1"}
	var op *spb.Operation
	waitRaftScenario(t, ctx, "discovered leaders in both regions", func() bool {
		list, listErr := admin.GetCandidates(ctx, &spb.GetCandidatesRequest{})
		if listErr != nil {
			t.Fatal(listErr)
		}
		if len(list.Candidates) == 0 {
			return false
		}
		if len(list.Candidates) != 1 || list.NextShardId != "1" || list.Candidates[0].ShardId != "1" ||
			list.Candidates[0].RaftGroupIdsByRegion["a"] != "a1" || list.Candidates[0].RaftGroupIdsByRegion["b"] != "b1" {
			t.Fatalf("unexpected candidates: %v", list)
		}
		op, err = admin.AddShard(ctx, req)
		if err != nil && status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
		return err == nil
	})
	if _, err := admin.AddShard(ctx, req); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate accepted: %v", err)
	}
	select {
	case api := <-staleLeader:
		view, err := api.GetConfig(ctx, &cp.GetConfigRequest{Kind: cp.AgentKind_AGENT_KIND_GATEWAY, NodeId: "observer"})
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := cpconfig.FromProto(view.Config)
		if err != nil {
			t.Fatal(err)
		}
		p, ok := cfg.Assignment("a", 1)
		if !ok || p.ObservedTerm == 0 || p.Ready || len(p.ReadyReplicaNodeIDs) != 0 || view.Topology.Current["a"].Buckets[0].GroupId != "a0" {
			t.Fatalf("unexpected placement before a1 received the catalog: %+v", p)
		}
	case <-ctx.Done():
		t.Fatal("no post-admission heartbeat from a1")
	}
	if got, err := a.Get(ctx, &pb.GetRequest{Key: key}); err != nil || got.Rev != first.Rev || !strings.HasPrefix(got.ServedBy.Instance, "a0-") {
		t.Fatalf("source stopped serving before the destination received the catalog: %v %v", got, err)
	}
	del := &pb.DeleteRequest{Key: removed, IdempotencyKey: new("delete-during-add")}
	if d, err := a.Delete(ctx, del); err != nil || d.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete: %v %v", d, err)
	}
	close(release)
	last := first
	var stoppedLeader *node.Node
	for i := 0; ; i++ {
		last = put(key, fmt.Sprint(i), &last.Rev)
		read, err := a.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil || read.Rev != last.Rev || string(read.Data) != fmt.Sprint(i) {
			t.Fatalf("read during move: %v %v", read, err)
		}
		progress, err := admin.GetOperation(ctx, &spb.GetOperationRequest{OperationId: op.Id})
		if err != nil || progress.GetStatus() == "BLOCKED" {
			t.Fatalf("progress: %v %v", progress, err)
		}
		// Kill the receiving leader after it has already taken ownership
		// of some buckets. Both peers must finish the same plan under Raft.
		if p := progress.Regions["b"]; stoppedLeader == nil && p.Completed > 0 && p.Completed < p.Total {
			for _, n := range nodes {
				if st := n.Status(); st.GroupID == "b1" && st.Role == "StateLeader" {
					n.Close()
					stoppedLeader = n
					break
				}
			}
		}
		if progress.Status == "DONE" {
			if stoppedLeader == nil {
				t.Fatal("transfer finished without exercising a leader change")
			}
			t.Logf("%d conditional writes and reads, %v", i+1, progress)
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if replay, err := a.Put(ctx, seed); err != nil || replay.GetRev() != first.Rev || !strings.HasPrefix(replay.GetServedBy().GetInstance(), "a1-") {
		t.Fatalf("put replay on new owner: %v %v", replay, err)
	}
	if replay, err := b.Delete(ctx, del); err != nil || replay.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete replay on new owner: %v %v", replay, err)
	}
	final := put(key, "complete", &last.Rev)
	if !strings.HasPrefix(final.GetServedBy().GetInstance(), "a1-") {
		t.Fatal("write did not change owner", final)
	}
	top, err := admin.GetConfig(ctx, &spb.GetConfigRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for region, current := range top.Current {
		for id, r := range current.Buckets {
			if r.ShardId != top.Target[id] || (id < 64 && r.Epoch != 2) || (id >= 64 && r.Epoch != 1) {
				t.Fatalf("route %s %d: %v", region, id, r)
			}
		}
	}
	waitRaftScenario(t, ctx, "replication and cleanup", func() bool {
		read, err := b.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil || read.Rev != final.Rev || string(read.Data) != "complete" || !strings.HasPrefix(read.ServedBy.Instance, "b1-") {
			return false
		}
		for _, n := range nodes {
			if n == stoppedLeader {
				continue
			}
			got := n.Store().Peek(key, 0)
			if n.Status().ShardID == 0 && got.Status != store.GetMiss || n.Status().ShardID == 1 && got.LatestRev != final.Rev {
				return false
			}
		}
		return true
	})
	for _, c := range []pb.CacheGatewayClient{a, b} {
		if _, err := c.BatchPut(ctx, &pb.BatchPutRequest{Items: []*pb.PutRequest{{Key: key}, {Key: keep}}}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("cross-shard batch accepted: %v", err)
		}
		history, err := c.Get(ctx, &pb.GetRequest{Key: key, Rev: last.Rev})
		if err != nil || history.Rev != last.Rev || history.LatestRev != final.Rev {
			t.Fatalf("history: %v %v", history, err)
		}
		gone, err := c.Get(ctx, &pb.GetRequest{Key: removed})
		if err != nil || gone.Status != pb.GetStatus_GET_STATUS_MISS {
			t.Fatalf("delete lost: %v %v", gone, err)
		}
		stayed, err := c.Get(ctx, &pb.GetRequest{Key: keep})
		if err != nil || string(stayed.Data) != "retained" {
			t.Fatalf("unmoved key: %v %v", stayed, err)
		}
	}
}
