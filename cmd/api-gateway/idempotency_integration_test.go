package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cpb "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/statestore"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/sdk"
	"github.com/OraCache/oracache/shardraft"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

type idempotencyFixture struct {
	ctx      context.Context
	endpoint string
	connect  func(*testing.T) pb.CacheGatewayClient
	members  []*node.Node
	stop     []func()
	poller   *gateway.Poller
	replica  *controlledReceiver
	cpAddr   string
	probes   chan struct{}
}

type controlledReceiver struct {
	rpb.UnimplementedReplicationServiceServer
	allow   atomic.Bool
	applied chan *rpb.Entry
}

func (r *controlledReceiver) Replicate(_ context.Context, req *rpb.ReplicateRequest) (*rpb.ReplicateResponse, error) {
	if !r.allow.Load() {
		return nil, status.Error(codes.Unavailable, "delivery paused by test")
	}
	r.applied <- req.Entry
	return &rpb.ReplicateResponse{AppliedId: req.Entry.Id}, nil
}

func newIdempotencyFixture(t *testing.T, interceptor grpc.UnaryServerInterceptor, disabled int, clocks ...*clockFault) *idempotencyFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	memory := statestore.NewMemory()
	startServer := func(listener net.Listener, srv *grpc.Server) {
		go func() { _ = srv.Serve(listener) }()
		t.Cleanup(srv.Stop)
	}
	cpListen, replicaListen, clientListen := raftTestListener(t), raftTestListener(t), raftTestListener(t)
	cpServer := grpc.NewServer()
	cpb.RegisterControlPlaneAPIServer(cpServer, cpapi.New(memory, cpapi.WithLogger(logger)))
	startServer(cpListen, cpServer)
	receiver := &controlledReceiver{applied: make(chan *rpb.Entry, 16)}
	receiverServer := grpc.NewServer()
	rpb.RegisterReplicationServiceServer(receiverServer, receiver)
	startServer(replicaListen, receiverServer)

	const master, slave = "region-a", "region-b"
	topology := &cpconfig.Config{
		Revision: 1, PartitionCount: 1,
		Regions: []cpconfig.Region{{ID: master, Role: cpconfig.RegionRoleMaster}, {ID: slave, Role: cpconfig.RegionRoleSlave}},
	}
	var peers []node.Peer
	var clientListeners, raftListeners []net.Listener
	assignment := cpconfig.PartitionAssignment{Region: master, LeaderNodeID: "node-1"}
	probes := make(chan struct{}, 10)
	for i := range 3 {
		g, r := raftTestListener(t), raftTestListener(t)
		clientListeners, raftListeners = append(clientListeners, g), append(raftListeners, r)
		id := fmt.Sprintf("node-%d", i+1)
		raftURL := "http://" + r.Addr().String()
		if i == disabled {
			oldWire := capabilityProxy(t, raftURL, func() bool {
				select {
				case probes <- struct{}{}:
				default:
				}
				return false
			})
			raftURL = oldWire
		} else if len(clocks) != 0 {
			raftURL = clockProxy(t, raftURL, clocks[i])
		}
		peers = append(peers, node.Peer{ID: uint64(i + 1), NodeID: id, ClientAddr: g.Addr().String(), RaftURL: raftURL + "/raft"})
		topology.Nodes = append(topology.Nodes, cpconfig.Node{ID: id, Region: master, Address: g.Addr().String()})
		assignment.ReplicaNodeIDs = append(assignment.ReplicaNodeIDs, id)
	}
	topology.Nodes = append(topology.Nodes, cpconfig.Node{ID: "replica", Region: slave, Address: replicaListen.Addr().String()})
	topology.Partitions = []cpconfig.PartitionAssignment{
		assignment, {Region: slave, LeaderNodeID: "replica", ReplicaNodeIDs: []string{"replica"}},
	}
	if err := memory.ApplyConfig(ctx, topology); err != nil {
		t.Fatal(err)
	}
	// The controlled replica is only a receiver, not a Storage Node.
	// Publish its liveness as the current sender excludes dead CP routes.
	if _, err := memory.UpsertHeartbeat(ctx, statestore.Heartbeat{
		NodeID: "replica", Region: slave, Instance: "replica", ReceivedAt: time.Now(),
		Partitions: []statestore.PartitionStatus{{LeaderID: "replica", Ready: true}},
	}); err != nil {
		t.Fatal(err)
	}
	fixture := &idempotencyFixture{ctx: ctx, endpoint: clientListen.Addr().String(), replica: receiver, cpAddr: cpListen.Addr().String(), probes: probes}
	for i, peer := range peers {
		election := 7
		if i == disabled {
			election = 200
		}
		member, err := node.New(node.Config{
			NodeID: peer.NodeID, Region: master, GroupID: "idem-e2e", PeerID: peer.ID, Peers: peers,
			GRPCListener: clientListeners[i], RaftListener: raftListeners[i], CPAddr: cpListen.Addr().String(),
			HeartbeatInterval: 40 * time.Millisecond, ConfigPullInterval: 40 * time.Millisecond,
			TickInterval: 20 * time.Millisecond, ElectionTicks: election, SnapshotEntries: 4, Logger: logger,
			Store:       store.Config{MaxBytes: 16 << 20},
			Replication: replication.Config{TargetRegions: []string{slave}, OutboxLimit: 4},
			Idempotency: node.IdempotencyConfig{Enabled: i != disabled},
		})
		if err != nil {
			t.Fatal(err)
		}
		memberCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- member.Run(memberCtx) }()
		stopMember := sync.OnceFunc(func() {
			stop()
			if err := <-done; err != nil {
				t.Errorf("storage %s: %v", peer.NodeID, err)
			}
		})
		fixture.members, fixture.stop = append(fixture.members, member), append(fixture.stop, stopMember)
		t.Cleanup(stopMember)
	}
	router := testRouter(t, master)
	fixture.poller = gateway.NewPoller(cpb.NewControlPlaneAPIClient(raftTestClient(t, cpListen)), router, "idempotency-e2e")
	fixture.poller.Logger, fixture.poller.RPCTimeout = logger, 350*time.Millisecond
	forwarder := &gateway.Forwarder{Router: router, Logger: logger}
	t.Cleanup(forwarder.Close)
	apiServer := grpc.NewServer(grpc.UnaryInterceptor(interceptor))
	pb.RegisterCacheGatewayServer(apiServer, forwarder)
	startServer(clientListen, apiServer)
	fixture.connect = func(t *testing.T) pb.CacheGatewayClient {
		return pb.NewCacheGatewayClient(raftTestClient(t, clientListen))
	}
	return fixture
}

func (f *idempotencyFixture) waitLeader(t *testing.T, afterTerm uint64, enabled bool) int {
	t.Helper()
	var result int
	waitRaftScenario(t, f.ctx, "ready Raft leader and Gateway route", func() bool {
		if f.poller.Refresh(f.ctx) != nil {
			return false
		}
		route, err := f.poller.Router.WriteLeader(0)
		if err != nil {
			return false
		}
		for i, member := range f.members {
			s := member.Status()
			if s.Role == "StateLeader" && s.Ready && s.Term > afterTerm && s.IdempotencyEnabled == enabled && route.Address == member.GRPCAddr() {
				result = i
				return true
			}
		}
		return false
	})
	return result
}

func waitValue[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func passThrough(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	return next(ctx, req)
}

func TestIdempotentSDKLostReplyLeaderFailover(t *testing.T) {
	type applied struct {
		id    string
		reply *pb.PutResponse
	}
	first, second := make(chan applied, 1), make(chan string, 2)
	release := make(chan struct{})
	var attempts atomic.Int32
	cluster := newIdempotencyFixture(t, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		put, ok := req.(*pb.PutRequest)
		if !ok || put.GetIdempotencyKey() == "" {
			return passThrough(ctx, req, info, next)
		}
		if attempts.Add(1) != 1 {
			second <- put.GetIdempotencyKey()
			return next(ctx, req)
		}
		response, err := next(ctx, req)
		if err != nil {
			return nil, err
		}
		first <- applied{id: put.GetIdempotencyKey(), reply: response.(*pb.PutResponse)}
		select {
		case <-release:
			return nil, status.Error(codes.Unavailable, "drop already applied reply")
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}, -1)
	old := cluster.waitLeader(t, 0, true)
	gateway := cluster.connect(t)
	client, err := sdk.New(gateway, sdk.Options{MaxAttempts: 2, AttemptTimeout: 4 * time.Second, TotalTimeout: 9 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		reply *pb.PutResponse
		err   error
	}
	done := make(chan result, 1)
	go func() {
		out, err := client.Put(cluster.ctx, &pb.PutRequest{Key: "profile", Data: []byte("first")}, "")
		done <- result{out, err}
	}()

	original := waitValue(t, cluster.ctx, first)
	if original.id == "" || original.reply.GetRev() != 1 || original.reply.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatalf("first apply: %v", original.reply)
	}
	oldTerm := cluster.members[old].Status().Term
	cluster.stop[old]()
	newLeader := cluster.waitLeader(t, oldTerm, true)
	close(release)
	replay := waitValue(t, cluster.ctx, done)
	retryID := waitValue(t, cluster.ctx, second)
	if replay.err != nil || replay.reply.GetRev() != original.reply.GetRev() ||
		replay.reply.GetStatus() != original.reply.GetStatus() || retryID != original.id || attempts.Load() != 2 ||
		replay.reply.GetServedBy().GetInstance() == original.reply.GetServedBy().GetInstance() {
		t.Fatalf("original %v; replay %v, %v; same ID %t; attempts %d", original.reply, replay.reply, replay.err, retryID == original.id, attempts.Load())
	}
	if versions := cluster.members[newLeader].Store().Versions("profile"); len(versions) != 1 || versions[0].Rev != original.reply.Rev {
		t.Fatalf("stored revisions after replay: %v", versions)
	}
	if pending := idempotencyOutboxPending(t, cluster.ctx, cluster.members[newLeader]); pending != 1 {
		t.Fatalf("expected one queued outbox event, got %v", pending)
	}
	cluster.replica.allow.Store(true)
	event := waitValue(t, cluster.ctx, cluster.replica.applied)
	if event.Id != 1 || len(event.Versions) != 1 || event.Versions[0].Rev != original.reply.Rev {
		t.Fatalf("delivered event: %v", event)
	}
	waitRaftScenario(t, cluster.ctx, "outbox ACK committed", func() bool {
		return idempotencyOutboxPending(t, cluster.ctx, cluster.members[newLeader]) == 0
	})
}

func idempotencyOutboxPending(t *testing.T, ctx context.Context, member *node.Node) float64 {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+member.RaftAddr()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	metrics := families["oracache_replication_outbox_pending"].GetMetric()
	if len(metrics) != 1 {
		t.Fatal("outbox gauge missing")
	}
	return metrics[0].GetGauge().GetValue()
}

func TestIdempotentSDKRecoversAfterClientProcessDies(t *testing.T) {
	committed := make(chan *pb.PutResponse, 1)
	var attempts atomic.Int32
	cluster := newIdempotencyFixture(t, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		put, ok := req.(*pb.PutRequest)
		if !ok || put.GetIdempotencyKey() == "" || attempts.Add(1) > 1 {
			return next(ctx, req)
		}
		response, err := next(ctx, req)
		if err != nil {
			return nil, err
		}
		committed <- response.(*pb.PutResponse)
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}, -1)
	leader := cluster.waitLeader(t, 0, true)
	id, err := sdk.NewIdempotencyKey()
	if err != nil {
		t.Fatal(err)
	}
	wire := &pb.PutRequest{IdempotencyKey: new(id), Key: "crash", Data: []byte("saved")}
	bytes, err := protojson.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(t.TempDir(), "persisted-mutation.json")
	if err := os.WriteFile(name, bytes, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(cluster.ctx, os.Args[0], "-test.run=^TestIdempotencyCrashClientHelper$")
	cmd.Env = append(os.Environ(), "ORACACHE_TEST_CRASH_STATE="+name, "ORACACHE_TEST_CRASH_ENDPOINT="+cluster.endpoint)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	wait := sync.OnceFunc(func() { _ = cmd.Wait() })
	t.Cleanup(func() { _ = cmd.Process.Kill(); wait() })
	first := waitValue(t, cluster.ctx, committed)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	wait()

	// Reconstruct application state and SDK from the durable mutation.
	saved, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var recovered pb.PutRequest
	if err := protojson.Unmarshal(saved, &recovered); err != nil {
		t.Fatal(err)
	}
	client, err := sdk.New(cluster.connect(t), sdk.Options{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	replay, err := client.Put(cluster.ctx, &recovered, "")
	if err != nil || replay.GetRev() != first.GetRev() || replay.GetStatus() != first.GetStatus() || attempts.Load() != 2 {
		t.Fatalf("after process death: %v, %v; original %v", replay, err, first)
	}
	if versions := cluster.members[leader].Store().Versions("crash"); len(versions) != 1 || idempotencyOutboxPending(t, cluster.ctx, cluster.members[leader]) != 1 {
		t.Fatal("recovery added a second effect")
	}
}

func TestIdempotencyCrashClientHelper(t *testing.T) {
	name := os.Getenv("ORACACHE_TEST_CRASH_STATE")
	if name == "" {
		return
	}
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var wire pb.PutRequest
	if err := protojson.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	connection, err := grpc.NewClient(os.Getenv("ORACACHE_TEST_CRASH_ENDPOINT"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client, err := sdk.New(pb.NewCacheGatewayClient(connection), sdk.Options{MaxAttempts: 1, AttemptTimeout: 10 * time.Second, TotalTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Put(t.Context(), &wire, "")
	t.Fatalf("expected process to be killed during the request, received %v", err)
}

func capabilityProxy(t *testing.T, dest string, allow func() bool) string {
	t.Helper()
	address, err := url.Parse(dest)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(address)
	forward.ErrorLog = log.New(io.Discard, "", 0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && !allow() {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestIdempotentGroupGatesMixedVersionsAndMembership(t *testing.T) {
	cluster := newIdempotencyFixture(t, passThrough, 2)
	leader := cluster.waitLeader(t, 0, false)
	if leader == 2 {
		t.Fatal("expected capable leader")
	}
	member := cluster.members[leader]
	gateway := cluster.connect(t)
	for range 2 {
		waitValue(t, cluster.ctx, cluster.probes)
	}
	req := &pb.PutRequest{IdempotencyKey: new("mixed-voter"), Key: "key"}
	before := member.Status().LastIndex
	if _, err := gateway.Put(cluster.ctx, req); status.Code(err) != codes.Unimplemented {
		t.Fatalf("mixed voters accepted protected write: %v", err)
	}
	if member.Status().LastIndex != before {
		t.Fatal("unsupported write reached Raft proposal")
	}
	if result, err := gateway.Put(cluster.ctx, &pb.PutRequest{Key: "legacy"}); err != nil || result.GetRev() != 1 {
		t.Fatalf("legacy Put: %v, %v", result, err)
	}

	// An old learner advertises its legacy wire behavior on the Raft listener.
	oldProbes := make(chan struct{}, 8)
	oldLearner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			select {
			case oldProbes <- struct{}{}:
			default:
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(oldLearner.Close)
	old := shardraft.Peer{ID: 4, NodeID: "legacy-learner", Address: "127.0.0.1:1", RaftAddress: oldLearner.URL + "/raft"}
	if _, err := member.AddLearner(cluster.ctx, "old-learner", old); err != nil {
		t.Fatal(err)
	}
	if _, err := member.RemoveNode(cluster.ctx, "remove-old-voter", 3); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		waitValue(t, cluster.ctx, oldProbes)
	}
	if _, err := gateway.Put(cluster.ctx, req); status.Code(err) != codes.Unimplemented {
		t.Fatalf("mixed learner accepted protected write: %v", err)
	}
	if _, err := member.RemoveNode(cluster.ctx, "remove-old-learner", old.ID); err != nil {
		t.Fatal(err)
	}
	leader = cluster.waitLeader(t, 0, true)
	member = cluster.members[leader]
	old.ID = 5
	if _, err := member.AddLearner(cluster.ctx, "block-old-learner", old); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("enabled group accepted incompatible learner: %v", err)
	}

	// Get a Format 3 checkpoint in the leader before joining a compatible learner.
	original, err := gateway.Put(cluster.ctx, req)
	if err != nil || original.GetRev() != 2 {
		t.Fatalf("first protected write: %v, %v", original, err)
	}
	applied := member.Status().AppliedIndex
	for range 4 {
		if _, err := gateway.Put(cluster.ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	waitRaftScenario(t, cluster.ctx, "protected write in snapshot", func() bool {
		return member.Status().SnapshotIndex >= applied
	})
	learner := startIdempotencyLearner(t, cluster, member, leader)
	waitRaftScenario(t, cluster.ctx, "compatible learner restores enabled snapshot", func() bool {
		s := learner.node.Status()
		return s.IsLearner && s.IdempotencyEnabled && s.SnapshotIndex >= applied
	})
	if got := learner.node.Store().Peek("key", 0); got.LatestRev != original.Rev {
		t.Fatalf("learner restored wrong revision: %v", got)
	}
	learner.compatible.Store(false)
	if _, err := member.PromoteLearner(cluster.ctx, "block-incompatible-promotion", learner.peer.ID); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("incompatible promotion: %v", err)
	}
}

type learnerFixture struct {
	node       *node.Node
	peer       shardraft.Peer
	compatible atomic.Bool
}

func startIdempotencyLearner(t *testing.T, cluster *idempotencyFixture, leader *node.Node, leaderIndex int) *learnerFixture {
	t.Helper()
	client, raft := raftTestListener(t), raftTestListener(t)
	f := &learnerFixture{}
	f.compatible.Store(true)
	f.peer = shardraft.Peer{
		ID: 6, NodeID: "new-learner", Address: client.Addr().String(),
		RaftAddress: capabilityProxy(t, "http://"+raft.Addr().String(), f.compatible.Load) + "/raft",
	}
	leaderPeer := node.Peer{
		ID: leader.Status().PeerID, NodeID: fmt.Sprintf("node-%d", leaderIndex+1),
		ClientAddr: leader.GRPCAddr(), RaftURL: "http://" + leader.RaftAddr() + "/raft",
	}
	local := node.Peer{ID: f.peer.ID, NodeID: f.peer.NodeID, ClientAddr: f.peer.Address, RaftURL: f.peer.RaftAddress}
	var err error
	f.node, err = node.New(node.Config{
		NodeID: f.peer.NodeID, Region: "region-a", GroupID: "idem-e2e", PeerID: f.peer.ID,
		Join: true, Peers: []node.Peer{local, leaderPeer}, GRPCListener: client, RaftListener: raft,
		CPAddr: cluster.cpAddr, SnapshotEntries: 4, TickInterval: 20 * time.Millisecond,
		Store: store.Config{MaxBytes: 16 << 20}, Replication: replication.Config{TargetRegions: []string{"region-b"}, OutboxLimit: 4},
		Idempotency: node.IdempotencyConfig{Enabled: true}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(cluster.ctx)
	done := make(chan error, 1)
	go func() { done <- f.node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("learner: %v", err)
		}
	})
	waitRaftScenario(t, cluster.ctx, "learner process started", func() bool { return f.node.Status().Running })
	if _, err := leader.AddLearner(cluster.ctx, "compatible-learner", f.peer); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestIdempotentConcurrentSDKCallsApplyOneBatch(t *testing.T) {
	cluster := newIdempotencyFixture(t, passThrough, -1)
	leader := cluster.waitLeader(t, 0, true)
	client, err := sdk.New(cluster.connect(t), sdk.Options{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	const calls = 8
	type result struct {
		out *pb.BatchPutResponse
		err error
	}
	done, start := make(chan result, calls), make(chan struct{})
	for range calls {
		go func() {
			<-start
			out, err := client.BatchPut(cluster.ctx, &pb.BatchPutRequest{Items: []*pb.PutRequest{
				{Key: "concurrent", ExpectedRev: new(uint64), Data: []byte("first")},
				{Key: "concurrent", Data: []byte("second")},
			}}, "same-batch")
			done <- result{out, err}
		}()
	}
	close(start)
	for range calls {
		res := waitValue(t, cluster.ctx, done)
		items := res.out.GetItems()
		if res.err != nil || len(items) != 2 || items[0].Rev != 1 || items[1].Rev != 2 {
			t.Fatalf("concurrent batch: %v, %v", res.out, res.err)
		}
	}
	if n := idempotencyOutboxPending(t, cluster.ctx, cluster.members[leader]); n != 2 {
		t.Fatalf("expected exactly two events for one batch, got %v", n)
	}
	for _, member := range cluster.members {
		waitRaftScenario(t, cluster.ctx, "batch reached replica", func() bool {
			return member.Store().Peek("concurrent", 0).LatestRev == 2
		})
		if versions := member.Store().Versions("concurrent"); len(versions) != 2 ||
			string(versions[0].Data) != "first" || string(versions[1].Data) != "second" {
			t.Fatalf("replica applied different order: %v", versions)
		}
	}
}

type clockFault struct {
	offset  atomic.Int64
	samples chan time.Duration
}

func clockProxy(t *testing.T, dest string, clock *clockFault) string {
	t.Helper()
	address, err := url.Parse(dest)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(address)
	forward.ErrorLog = log.New(io.Discard, "", 0)
	forward.ModifyResponse = func(response *http.Response) error {
		if response.Request.Method != http.MethodGet || response.StatusCode != http.StatusOK {
			return nil
		}
		defer response.Body.Close()
		var sample struct {
			Policy string
			PeerID uint64
			Wall   time.Time
			Stable bool
		}
		if err := json.NewDecoder(response.Body).Decode(&sample); err != nil {
			return err
		}
		offset := time.Duration(clock.offset.Load())
		sample.Wall = sample.Wall.Add(offset)
		data, err := json.Marshal(sample)
		if err != nil {
			return err
		}
		response.ContentLength = int64(len(data))
		response.Header.Set("Content-Length", fmt.Sprint(len(data)))
		response.Body = io.NopCloser(bytes.NewReader(data))
		select {
		case clock.samples <- offset:
		default:
		}
		return nil
	}
	server := httptest.NewServer(forward)
	t.Cleanup(server.Close)
	return server.URL
}

func TestIdempotentGCRequiresFreshClockAgreementAfterLeaderChange(t *testing.T) {
	clocks := make([]*clockFault, 3)
	for i := range clocks {
		clocks[i] = &clockFault{samples: make(chan time.Duration, 32)}
	}
	cluster := newIdempotencyFixture(t, passThrough, -1, clocks...)
	old := cluster.waitLeader(t, 0, true)
	gateway := cluster.connect(t)
	seed := &pb.PutRequest{IdempotencyKey: new("retained"), Key: "key"}
	if out, err := gateway.Put(cluster.ctx, seed); err != nil || out.GetRev() != 1 {
		t.Fatalf("seed protected write: %v, %v", out, err)
	}
	term := cluster.members[old].Status().Term
	cluster.stop[old]()
	index := cluster.waitLeader(t, term, true)
	newLeader := cluster.members[index]
	follower := clocks[3-old-index]

	// Bias the remaining witness both ways relative to the new leader. The Raft
	// idempotency cutoff must not advance, even as TTL entries are applied.
	for offsetIndex, offset := range []time.Duration{3 * time.Second, -3 * time.Second} {
		follower.offset.Store(int64(offset))
		if offsetIndex == 0 {
			if _, err := newLeader.RemoveNode(cluster.ctx, "remove-stopped-leader", uint64(old+1)); err != nil {
				t.Fatal(err)
			}
		}
		waitRaftScenario(t, cluster.ctx, "stable membership and applied log index", func() bool {
			s := newLeader.Status()
			return !newLeader.Membership().Joint && s.LastIndex == s.AppliedIndex
		})
		before := newLeader.Status().IdempotencyClock
		for seen := 0; seen < 2; {
			if waitValue(t, cluster.ctx, follower.samples) == offset {
				seen++
			}
		}
		if newLeader.Status().IdempotencyClock != before {
			t.Fatalf("GC proposed while the new leader disagreed by %s with its witness", offset)
		}
	}
	follower.offset.Store(0)
	before := newLeader.Status().IdempotencyClock
	waitRaftScenario(t, cluster.ctx, "committed expiration cutoff after clocks agree", func() bool {
		return newLeader.Status().IdempotencyClock > before
	})
	out, err := gateway.Put(cluster.ctx, seed)
	if err != nil || out.GetRev() != 1 {
		t.Fatalf("forward/backward clock faults lost protected result: %v, %v", out, err)
	}
}
