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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Real CP, two public Gateways and four three-voter groups, each replica
// with its own gRPC and HTTP Raft listeners. All changes go through Gateway.
func startShardingCluster(t *testing.T, ctx context.Context, storage store.Config) (*grpc.ClientConn, *grpc.ClientConn, []*node.Node, *cpconfig.Config) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cpLis := raftTestListener(t)
	cfg := &cpconfig.Config{Revision: 1, PartitionCount: 2, BucketCount: partition.DefaultCount, Regions: []cpconfig.Region{{ID: "a", Role: cpconfig.RegionRoleMaster}, {ID: "b", Role: cpconfig.RegionRoleSlave}}}
	var nodes []*node.Node
	for shard := range cfg.PartitionCount {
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
				cfg.Nodes = append(cfg.Nodes, cpconfig.Node{ID: id, Region: region.ID, Address: peer.ClientAddr, RaftAddress: peer.RaftURL})
				a.ReplicaNodeIDs = append(a.ReplicaNodeIDs, id)
			}
			a.LeaderNodeID = peers[0].NodeID
			cfg.Partitions = append(cfg.Partitions, a)
			rc := replication.Config{TargetRegions: []string{"b"}}
			if region.ID == "b" {
				rc = replication.Config{SourceRegion: "a", SourceGroupID: fmt.Sprintf("a%d", shard)}
			}
			for i, p := range peers {
				n, err := node.New(node.Config{BucketRouting: true, NodeID: p.NodeID, Region: region.ID, GroupID: group, ShardID: shard, PeerID: p.ID, Peers: peers,
					GRPCListener: rpc[i], RaftListener: raft[i], CPAddr: cpLis.Addr().String(), HeartbeatInterval: 100 * time.Millisecond,
					ConfigPullInterval: time.Minute, TickInterval: 30 * time.Millisecond, ElectionTicks: 20, Replication: rc, Store: storage, SnapshotEntries: 64, Logger: log})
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
	server := grpc.NewServer()
	api := cpapi.New(catalog, cpapi.WithLogger(log))
	cp.RegisterControlPlaneAPIServer(server, api)
	if err := api.RegisterShards(server); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(api.Close)
	go server.Serve(cpLis)
	t.Cleanup(server.Stop)
	for _, n := range nodes {
		done := make(chan error, 1)
		go func() { done <- n.Run(ctx) }()
		t.Cleanup(func() {
			n.Close()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	cpConn := raftTestClient(t, cpLis)
	connect := func(region string) *grpc.ClientConn {
		router := testRouter(t, region)
		poller := gateway.NewPoller(cp.NewControlPlaneAPIClient(cpConn), router, "gw-"+region)
		poller.Admin = spb.NewShardAdminClient(cpConn)
		poller.Logger = log
		// A stale owner rejection has to trigger an immediate pull.
		poller.Interval = time.Minute
		waitRaftScenario(t, ctx, "all shard leaders", func() bool {
			if poller.Refresh(ctx) != nil {
				return false
			}
			routes := router.Routes()
			return routes.MissingReads() == 0 && routes.MissingWrites() == 0
		})
		go poller.Run(ctx)
		lis := raftTestListener(t)
		_, stop := serveGateway(lis, poller, cpmetrics.NewRegistry(), log)
		t.Cleanup(stop)
		return raftTestClient(t, lis)
	}
	return connect("a"), connect("b"), nodes, cfg
}

func TestGatewayReplicatesEvictionAcrossBuckets(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ca, cb, _, _ := startShardingCluster(t, ctx, store.Config{MaxBytes: 12 << 10})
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

func TestOnlineShardingThroughGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	ca, cb, nodes, cfg := startShardingCluster(t, ctx, store.Config{})
	a, b := pb.NewCacheGatewayClient(ca), pb.NewCacheGatewayClient(cb)
	admin := spb.NewShardAdminClient(cb)
	keyIn := func(id uint32) string {
		for i := 0; ; i++ {
			key := fmt.Sprintf("user/%d", i)
			if partition.Of(key, partition.DefaultCount) == id {
				return key
			}
		}
	}
	key, keep, removed := keyIn(0), keyIn(90), keyIn(63)
	put := func(key, value string, rev *uint64) *pb.PutResponse {
		out, err := b.Put(ctx, &pb.PutRequest{Key: key, Data: []byte(value), ExpectedRev: rev})
		if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %s: %v %v", key, out, err)
		}
		return out
	}
	first := put(key, "seed", nil)
	put(keep, "retained", nil)
	put(removed, "delete", nil)
	waitRaftScenario(t, ctx, "initial replication", func() bool {
		v, err := b.Get(ctx, &pb.GetRequest{Key: removed})
		return err == nil && string(v.Data) == "delete"
	})
	if _, err := admin.AddShard(ctx, &spb.AddShardRequest{ShardId: "1", RaftGroupIdsByRegion: map[string]string{"a": "a1"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("incomplete catalog: %v", err)
	}
	req := &spb.AddShardRequest{ShardId: "1", RaftGroupIdsByRegion: map[string]string{"a": "a1", "b": "b1"}}
	op, err := admin.AddShard(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AddShard(ctx, req); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate accepted: %v", err)
	}
	if d, err := a.Delete(ctx, &pb.DeleteRequest{Key: removed}); err != nil || d.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete: %v %v", d, err)
	}
	last := first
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
		if progress.Status == "DONE" {
			t.Logf("%d conditional writes and reads, %v", i+1, progress)
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	final := put(key, "complete", &last.Rev)
	if !strings.HasPrefix(final.GetServedBy().GetInstance(), "a1-") {
		t.Fatal("write did not change owner", final)
	}
	top, err := admin.GetConfig(ctx, &spb.GetConfigRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, region := range cfg.Regions {
		for id, r := range top.Current[region.ID].Buckets {
			if r.ShardId != top.Target[id] || (id < 64 && r.Epoch != 2) || (id >= 64 && r.Epoch != 1) {
				t.Fatalf("route %s %d: %v", region.ID, id, r)
			}
		}
	}
	waitRaftScenario(t, ctx, "replication and cleanup", func() bool {
		read, err := b.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil || read.Rev != final.Rev || string(read.Data) != "complete" || !strings.HasPrefix(read.ServedBy.Instance, "b1-") {
			return false
		}
		for _, n := range nodes {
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
