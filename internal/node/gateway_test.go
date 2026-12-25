package node

import (
	"bytes"
	"context"
	"io"
	"log"
	"net"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"github.com/prometheus/client_golang/prometheus"
	"go.etcd.io/raft/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type gatewayFixture struct {
	server *cacheServer
	store  *store.Store
	client pb.CacheGatewayClient
	reg    *prometheus.Registry
}

// newGatewayFixture serves a single-member Raft group through the node's own
// borrowed registration and its real built-in metrics interceptor.
func newGatewayFixture(t *testing.T, mode shardraft.ReadMode, cfg store.Config) *gatewayFixture {
	t.Helper()
	s, err := store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sm := sharding.NewMachine(s, &spb.Group{GroupId: "r/s0/gw", ShardId: "0", Region: "r", MasterRegion: "r"}, 0, nil)
	network := shardraft.NewMemoryNetwork()
	inst, err := shardraft.NewInstance(shardraft.Config{
		RegionID: "r", ShardID: 0, GroupID: "r/s0/gw", PeerID: 1, Peers: []shardraft.Peer{{ID: 1}}, ReadMode: mode,
		TickInterval: 10 * time.Millisecond, ElectionTicks: 15, HeartbeatTicks: 1, RequestTimeout: 3 * time.Second,
		SnapshotEntries: 8, Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	}, sm, network)
	if err != nil {
		t.Fatal(err)
	}
	if err := network.Register(inst); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- inst.Run(context.Background()) }()
	t.Cleanup(func() { _ = inst.Close(); <-done })
	deadline := time.Now().Add(10 * time.Second)
	for st := inst.Status(); !(st.Running && st.Ready && st.Role == "StateLeader"); st = inst.Status() {
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
		time.Sleep(5 * time.Millisecond)
	}

	reg := prometheus.NewRegistry()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(cpmetrics.CacheRPCInterceptor(reg)))
	server := &cacheServer{CacheGatewayServer: shardraft.GatewayServer(inst), n: &Node{inst: inst, cfg: Config{BucketRouting: true}}}
	pb.RegisterCacheGatewayServer(srv, server)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &gatewayFixture{server: server, store: s, client: pb.NewCacheGatewayClient(conn), reg: reg}
}

func (f *gatewayFixture) counter(t *testing.T, operation, outcome, code string) float64 {
	t.Helper()
	families, err := f.reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range families {
		if fam.GetName() != "oracache_cache_rpc_total" {
			continue
		}
		for _, m := range fam.Metric {
			l := map[string]string{}
			for _, p := range m.Label {
				l[p.GetName()] = p.GetValue()
			}
			if l["operation"] == operation && l["outcome"] == outcome && l["grpc_code"] == code {
				return m.Counter.GetValue()
			}
		}
	}
	return 0
}

func fill(tag byte, n int) []byte { return bytes.Repeat([]byte{tag}, n) }

// TestBorrowedGatewayGetOverRealGRPC drives the registration the node uses over
// a real connection in both read modes: wire results, errors and stats must be
// those of an owning Get, and held bytes survive later updates and eviction.
func TestBorrowedGatewayGetOverRealGRPC(t *testing.T) {
	for name, mode := range map[string]shardraft.ReadMode{"linearizable": shardraft.Linearizable, "local": shardraft.Local} {
		t.Run(name, func(t *testing.T) {
			// Room for exactly two single-version 200-byte keys.
			f := newGatewayFixture(t, mode, store.Config{MaxVersions: 1, MaxValueBytes: 200, MaxBytes: 2 * (64 + 2 + 32 + 200)})
			ctx := context.Background()
			put := func(k string, v []byte) *pb.PutResponse {
				t.Helper()
				r, err := f.client.Put(ctx, &pb.PutRequest{Key: k, Data: v})
				if err != nil || r.Status != pb.PutStatus_PUT_STATUS_OK {
					t.Fatalf("put %s: %v %v", k, r, err)
				}
				return r
			}
			first := put("k1", fill('a', 200))
			// Check before serialization: the client always sees owned bytes.
			hit, err := f.server.Get(ctx, &pb.GetRequest{Key: "k1"})
			if err != nil || len(hit.Data) != 200 || &hit.Data[0] != &f.store.PeekBorrowed("k1", 0).Version.Data[0] {
				t.Fatal("direct gRPC GET did not borrow the arena payload", err)
			}

			g, err := f.client.Get(ctx, &pb.GetRequest{Key: "k1"})
			if err != nil || g.Status != pb.GetStatus_GET_STATUS_HIT || g.Rev != first.Rev || g.LatestRev != first.Rev || !bytes.Equal(g.Data, fill('a', 200)) {
				t.Fatalf("get: %v %v", g, err)
			}
			// Update, then evict k1 entirely; a response already received is a fresh message.
			put("k1", fill('b', 200))
			put("k2", fill('c', 200))
			put("k3", fill('d', 200))
			if f.store.Peek("k1", 0).Status != store.GetMiss {
				t.Fatal("control: k1 should be evicted")
			}
			if !bytes.Equal(g.Data, fill('a', 200)) {
				t.Fatal("client response changed")
			}
			if g, err := f.client.Get(ctx, &pb.GetRequest{Key: "k3"}); err != nil || !bytes.Equal(g.Data, fill('d', 200)) {
				t.Fatalf("get k3: %v %v", g, err)
			}
			if g, err := f.client.Get(ctx, &pb.GetRequest{Key: "k1"}); err != nil || g.Status != pb.GetStatus_GET_STATUS_MISS || g.Data != nil {
				t.Fatalf("miss: %v %v", g, err)
			}
			if g, err := f.client.Get(ctx, &pb.GetRequest{Key: "k3", Rev: 1}); err != nil || g.Status != pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND || g.LatestRev == 0 {
				t.Fatalf("version: %v %v", g, err)
			}
			if _, err := f.client.Get(ctx, &pb.GetRequest{}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("empty key: %v", err)
			}
			// The unchanged interceptor sees the same outcomes as before.
			for _, c := range []struct {
				outcome, code string
				want          float64
			}{{"hit", "OK", 2}, {"miss", "OK", 1}, {"version_not_found", "OK", 1}, {"none", "InvalidArgument", 1}} {
				if got := f.counter(t, "get", c.outcome, c.code); got != c.want {
					t.Errorf("get/%s/%s = %v, want %v", c.outcome, c.code, got, c.want)
				}
			}
			// A routed GET must still pass the bucket epoch fence.
			route, err := proto.Marshal(&spb.Route{GroupId: "r/s0/gw", ShardId: "0", Epoch: 2})
			if err != nil {
				t.Fatal(err)
			}
			routed := metadata.AppendToOutgoingContext(ctx, "oracache-route-bin", string(route))
			if _, err := f.client.Get(routed, &pb.GetRequest{Key: "k3"}); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("stale route: %v", err)
			}
			// Non-GET methods still go through the owning server.
			if r, err := f.client.Delete(ctx, &pb.DeleteRequest{Key: "k3"}); err != nil || r.Status != pb.DeleteStatus_DELETE_STATUS_DELETED {
				t.Fatalf("delete: %v %v", r, err)
			}
			bp, err := f.client.BatchPut(ctx, &pb.BatchPutRequest{Items: []*pb.PutRequest{{Key: "b1", Data: []byte("x")}}})
			if err != nil || len(bp.Items) != 1 {
				t.Fatalf("batch put: %v %v", bp, err)
			}
			bg, err := f.client.BatchGet(ctx, &pb.BatchGetRequest{Items: []*pb.GetRequest{{Key: "b1"}, {Key: "k3"}}})
			if err != nil || string(bg.Items[0].Data) != "x" || bg.Items[1].Status != pb.GetStatus_GET_STATUS_MISS {
				t.Fatalf("batch get: %v %v", bg, err)
			}
		})
	}
}

// TestBorrowedGetAliasesImmutableStorage proves the copy is actually gone for
// the borrowed path, while Get still returns private copies.
func TestBorrowedGetAliasesImmutableStorage(t *testing.T) {
	s, err := store.New(store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sm := NewStateMachine(s, &replication.State{})
	if _, err := s.Put("k", []byte("payload"), nil); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, _ := sm.GetBorrowed(ctx, &pb.GetRequest{Key: "k"})
	b, _ := sm.GetBorrowed(ctx, &pb.GetRequest{Key: "k"})
	if &a.Data[0] != &b.Data[0] {
		t.Fatal("borrowed reads must share the arena bytes")
	}
	c, _ := sm.Get(ctx, &pb.GetRequest{Key: "k"})
	d, _ := sm.Get(ctx, &pb.GetRequest{Key: "k"})
	if &c.Data[0] == &a.Data[0] || &c.Data[0] == &d.Data[0] {
		t.Fatal("Get must return private copies")
	}
	if _, err := sm.GetBorrowed(ctx, &pb.GetRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty key: %v", err)
	}
	if m, _ := sm.GetBorrowed(ctx, &pb.GetRequest{Key: "nope"}); m.Status != pb.GetStatus_GET_STATUS_MISS || m.Data != nil {
		t.Fatalf("miss: %v", m)
	}
}
