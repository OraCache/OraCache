package node

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/statestore"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestStorageCacheRPCsRejectKeysFromAnotherPartition(t *testing.T) {
	client, member, ctx := startCacheRoutingStorage(t, "group-1")
	owned, foreign := cacheRoutingKeys(t)
	putOwned := &pb.PutRequest{Key: owned, Data: []byte("belongs here")}
	putForeign := &pb.PutRequest{Key: foreign, Data: []byte("belongs elsewhere")}
	for _, test := range []struct {
		name string
		call func() error
	}{
		{"Get", func() error {
			_, err := client.Get(ctx, &pb.GetRequest{Key: foreign})
			return err
		}},
		{"Put", func() error {
			_, err := client.Put(ctx, putForeign)
			return err
		}},
		{"Delete", func() error {
			_, err := client.Delete(ctx, &pb.DeleteRequest{Key: foreign})
			return err
		}},
		{"BatchGet", func() error {
			_, err := client.BatchGet(ctx, &pb.BatchGetRequest{Items: []*pb.GetRequest{{Key: owned}, {Key: foreign}}})
			return err
		}},
		{"BatchPut", func() error {
			_, err := client.BatchPut(ctx, &pb.BatchPutRequest{Items: []*pb.PutRequest{putOwned, putForeign}})
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.call(); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("misrouted cache RPC: got %v, want FailedPrecondition", err)
			}
		})
	}
	if keys := member.Store().Stats().Keys; keys != 0 {
		t.Fatalf("rejected cache RPCs applied %d keys, want zero", keys)
	}

	result, err := client.Put(ctx, putOwned)
	if err != nil || result.GetStatus() != pb.PutStatus_PUT_STATUS_OK || result.GetRev() != 1 {
		t.Fatalf("write owned key: got %v, %v, want first revision", result, err)
	}
	malformed := &pb.BatchPutRequest{Items: []*pb.PutRequest{putOwned, {}}}
	if _, err := client.BatchPut(ctx, malformed); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("malformed batch on owned partition: got %v, want InvalidArgument", err)
	}
}

func TestStorageCacheRPCsRejectGroupOutsideCachedPlacement(t *testing.T) {
	client, member, ctx := startCacheRoutingStorage(t, "group-1-next")
	key, _ := cacheRoutingKeys(t)
	for _, test := range []struct {
		name string
		call func() error
	}{
		{"Get", func() error {
			_, err := client.Get(ctx, &pb.GetRequest{Key: key})
			return err
		}},
		{"Put", func() error {
			_, err := client.Put(ctx, &pb.PutRequest{Key: key, Data: []byte("data")})
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.call(); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("RPC sent to former group: got %v, want FailedPrecondition", err)
			}
		})
	}
	if keys := member.Store().Stats().Keys; keys != 0 {
		t.Fatalf("former group applied %d keys, want zero", keys)
	}
}

func TestProtectedMutationsUseCachedControlPlanePartitionCount(t *testing.T) {
	var cpAvailable atomic.Bool
	var refusedPulls atomic.Uint64
	cpOption := grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == controlplanev1.ControlPlaneAPI_GetConfig_FullMethodName && !cpAvailable.Load() {
			refusedPulls.Add(1)
			return nil, status.Error(codes.Unavailable, "Control Plane offline")
		}
		return handler(ctx, req)
	})
	client, member, ctx := startCacheRoutingStorageWithCP(t, "group-1", IdempotencyConfig{Enabled: true}, cpOption)
	waitForCacheRouting(t, ctx, "Raft idempotency enabled while CP is offline", func() bool {
		return member.Status().IdempotencyEnabled && refusedPulls.Load() > 0
	})
	owned, foreign := cacheRoutingKeys(t)
	put := &pb.PutRequest{Key: owned, Data: []byte("first"), IdempotencyKey: new("put")}
	if _, err := client.Put(ctx, put); status.Code(err) != codes.Unavailable {
		t.Fatalf("protected put before the first CP config: %v, want Unavailable", err)
	}

	cpAvailable.Store(true)
	waitForCacheRouting(t, ctx, "initial Control Plane config", func() bool { return member.agent.Config() != nil })
	first, err := client.Put(ctx, put)
	if err != nil || first.GetStatus() != pb.PutStatus_PUT_STATUS_OK || first.GetRev() != 1 {
		t.Fatalf("protected put on Partition 1 of 2: %v, %v", first, err)
	}
	cpAvailable.Store(false)
	pulls := refusedPulls.Load()
	waitForCacheRouting(t, ctx, "Control Plane outage", func() bool { return refusedPulls.Load() > pulls })

	replay, err := client.Put(ctx, put)
	if err != nil || replay.GetStatus() != first.GetStatus() || replay.GetRev() != first.GetRev() {
		t.Fatalf("protected replay during outage: %v, %v, want %v", replay, err, first)
	}
	batch := &pb.BatchPutRequest{IdempotencyKey: new("batch"), Items: []*pb.PutRequest{{Key: owned}, {Key: foreign}}}
	if _, err := client.BatchPut(ctx, batch); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("mixed-Partition protected batch during outage: %v, want FailedPrecondition", err)
	}
	batch.Items = batch.Items[:1]
	result, err := client.BatchPut(ctx, batch)
	if err != nil || len(result.GetItems()) != 1 || result.GetItems()[0].GetRev() != 2 {
		t.Fatalf("valid protected batch during outage: %v, %v", result, err)
	}
}

func cacheRoutingKeys(t *testing.T) (owned, foreign string) {
	t.Helper()
	var keys [2]string
	for i := range 32 {
		key := fmt.Sprintf("cache-routing-%d", i)
		keys[partition.Of(key, 2)] = key
		if keys[0] != "" && keys[1] != "" {
			return keys[1], keys[0]
		}
	}
	t.Fatal("test keys do not cover both partitions")
	return "", ""
}

func startCacheRoutingStorage(t *testing.T, expectedGroupID string) (pb.CacheGatewayClient, *Node, context.Context) {
	t.Helper()
	client, member, ctx := startCacheRoutingStorageWithCP(t, expectedGroupID, IdempotencyConfig{})
	waitForCacheRouting(t, ctx, "initial Control Plane config", func() bool { return member.agent.Config() != nil })
	return client, member, ctx
}

func startCacheRoutingStorageWithCP(t *testing.T, expectedGroupID string, idempotency IdempotencyConfig, opts ...grpc.ServerOption) (pb.CacheGatewayClient, *Node, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	listen := func() net.Listener {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		return listener
	}
	cpListener, clientListener, raftListener := listen(), listen(), listen()
	const region, nodeID = "a", "storage-partition-1"
	peer := Peer{ID: 1, NodeID: nodeID, ClientAddr: clientListener.Addr().String(), RaftURL: "http://" + raftListener.Addr().String() + "/raft"}
	memory := statestore.NewMemory()
	config := &cpconfig.Config{
		Revision: 1, PartitionCount: 2,
		Regions: []cpconfig.Region{{ID: region, Role: cpconfig.RegionRoleMaster}},
		Nodes: []cpconfig.Node{
			{ID: "storage-partition-0", Region: region, Address: "127.0.0.1:1"},
			{ID: nodeID, Region: region, Address: peer.ClientAddr},
		},
		Partitions: []cpconfig.PartitionAssignment{
			{Region: region, LeaderNodeID: "storage-partition-0", ReplicaNodeIDs: []string{"storage-partition-0"}},
			{Region: region, PartitionID: 1, GroupID: expectedGroupID, LeaderNodeID: nodeID, ReplicaNodeIDs: []string{nodeID}},
		},
	}
	if err := memory.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cp := grpc.NewServer(opts...)
	controlplanev1.RegisterControlPlaneAPIServer(cp, cpapi.New(memory, cpapi.WithLogger(logger)))
	go func() { _ = cp.Serve(cpListener) }()
	t.Cleanup(cp.Stop)
	member, err := New(Config{
		NodeID: nodeID, Region: region, ShardID: 1, GroupID: "group-1", PeerID: peer.ID, Peers: []Peer{peer},
		GRPCListener: clientListener, RaftListener: raftListener, CPAddr: cpListener.Addr().String(),
		HeartbeatInterval: 25 * time.Millisecond, ConfigPullInterval: 25 * time.Millisecond,
		TickInterval: 10 * time.Millisecond, ElectionTicks: 10, Logger: logger, Idempotency: idempotency, Store: store.Config{MaxBytes: 1 << 20},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- member.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	waitForCacheRouting(t, ctx, "Raft leader", func() bool { return member.Status().Ready })
	conn, err := grpc.NewClient(peer.ClientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewCacheGatewayClient(conn), member, ctx
}

func waitForCacheRouting(t *testing.T, ctx context.Context, description string, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}
