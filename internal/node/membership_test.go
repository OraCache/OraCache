package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Real Store + HTTP Raft + administrative HTTP + client gRPC. Start with three
// independent processes' worth of state, lose one, join an empty fourth node
// using only one seed, and replace the lost identity without restarting peers.
func TestHTTPMembershipReplacesLostStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var peers []node.Peer
	var configs []node.Config
	var nodes []*node.Node
	var clients []pb.CacheGatewayClient
	for i := 0; i < 4; i++ {
		g, r := storageListen(t), storageListen(t)
		peer := node.Peer{ID: uint64(i + 1), NodeID: fmt.Sprintf("node-%d", i+1), ClientAddr: g.Addr().String(), RaftURL: "http://" + r.Addr().String() + "/raft"}
		peers = append(peers, peer)
		configs = append(configs, node.Config{
			NodeID: peer.NodeID, PeerID: peer.ID, Region: "region-a", GroupID: "membership-http",
			GRPCListener: g, RaftListener: r, TickInterval: 10 * time.Millisecond, ElectionTicks: 20, SnapshotEntries: 8, RetainEntries: new(uint64),
			Store: store.Config{MaxBytes: 16 << 20}, MaxRaftWireBytes: 64 << 20,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		conn, err := grpc.NewClient(peer.ClientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		clients = append(clients, pb.NewCacheGatewayClient(conn))
	}
	wait := func(why string, check func() bool) {
		t.Helper()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for !check() {
			select {
			case <-tick.C:
			case <-ctx.Done():
				t.Fatal(why, ctx.Err())
			}
		}
	}
	for i := 0; i < 3; i++ {
		configs[i].Peers = peers[:3]
		nodes = append(nodes, startMembershipNode(t, ctx, configs[i]))
	}
	leader := -1
	wait("leader", func() bool {
		for i, n := range nodes {
			if s := n.Status(); s.Ready && s.Role == "StateLeader" {
				leader = i
				return true
			}
		}
		return false
	})
	for i := range 24 {
		r, err := clients[leader].Put(ctx, &pb.PutRequest{Key: "key", Data: fmt.Append(nil, i)})
		if err != nil || r.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("Put: %v %v", r, err)
		}
	}
	lost := (leader + 1) % 3
	nodes[lost].Close()
	configs[3].Join = true
	configs[3].Peers = []node.Peer{peers[leader], peers[3]}
	nodes = append(nodes, startMembershipNode(t, ctx, configs[3]))
	wait("join process running", func() bool { return nodes[3].Status().Running })
	if _, err := clients[3].Get(ctx, &pb.GetRequest{Key: "key"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("empty node served: %v", err)
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(httpClient.CloseIdleConnections)
	post := func(c shardraft.MembershipChange, group string) (int, []byte) {
		t.Helper()
		body, _ := json.Marshal(struct {
			GroupID string `json:"group_id"`
			shardraft.MembershipChange
		}{group, c})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+nodes[leader].RaftAddr()+"/membership", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, data
	}
	add := shardraft.MembershipChange{OperationID: "http-add", Action: "add-learner", Peer: shardraft.Peer{ID: 4, NodeID: peers[3].NodeID, Address: peers[3].ClientAddr, RaftAddress: peers[3].RaftURL}}
	if code, body := post(add, "wrong-group"); code != http.StatusBadRequest {
		t.Fatalf("cross-group change: %d %s", code, body)
	}
	invalid := add
	invalid.Peer.Address = "bad%"
	if code, body := post(invalid, configs[0].GroupID); code != http.StatusBadRequest {
		t.Fatalf("invalid learner gRPC address: %d %s", code, body)
	}
	if code, body := post(add, configs[0].GroupID); code != http.StatusOK {
		t.Fatalf("add: %d %s", code, body)
	}
	wait("learner restored versioned Store", func() bool {
		got := nodes[3].Store().Peek("key", 0)
		return string(got.Version.Data) == "23" && nodes[3].Status().IsLearner && nodes[3].Status().SnapshotIndex > 0
	})
	if nodes[3].Status().Ready {
		t.Fatal("learner advertised readiness")
	}
	replace := shardraft.MembershipChange{OperationID: "http-replace", Action: "replace", PeerID: 4, RemoveID: peers[lost].ID}
	wait("replace", func() bool {
		code, body := post(replace, configs[0].GroupID)
		if code != http.StatusOK && code != http.StatusConflict {
			t.Fatalf("replace: %d %s", code, body)
		}
		return code == http.StatusOK
	})
	wait("new member applied final configuration", func() bool {
		m := nodes[3].Membership()
		return nodes[3].Status().Ready && !m.Joint && len(m.Members) == 3
	})
	if m := nodes[3].Membership(); len(m.Members) != 3 {
		t.Fatalf("membership: %+v", m)
	}
	// The original acknowledgement can be lost: repeat after a leader change.
	nodes[leader].Close()
	wait("new leader", func() bool {
		for i, n := range nodes {
			if s := n.Status(); s.Running && s.Ready && s.Role == "StateLeader" {
				leader = i
				return true
			}
		}
		return false
	})
	if code, body := post(replace, configs[0].GroupID); code != http.StatusOK {
		t.Fatalf("retry after election: %d %s", code, body)
	}
	get, err := clients[leader].Get(ctx, &pb.GetRequest{Key: "key"})
	if err != nil || string(get.GetData()) != "23" || get.GetRev() != 24 {
		t.Fatalf("confirmed data lost: %v %v", get, err)
	}
	put, err := clients[leader].Put(ctx, &pb.PutRequest{Key: "key", Data: []byte("new quorum")})
	if err != nil || put.GetRev() != 25 {
		t.Fatalf("new quorum cannot write: %v %v", put, err)
	}
}

func startMembershipNode(t *testing.T, ctx context.Context, cfg node.Config) *node.Node {
	t.Helper()
	n, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	t.Cleanup(func() {
		n.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return n
}

func TestHTTPRaftConfigurationChecks(t *testing.T) {
	checkHTTPRaftConfiguration(t, func(configs []node.Config) {
		// Explicit defaults and omitted settings are equivalent.
		configs[1].Replication.OutboxLimit = 10000
		configs[1].Store.MaxBytes = store.DefaultMaxBytes
		configs[2].Replication.OutboxLimit = 1
		configs[3].Store.MaxVersions = 1
	})
}

func TestHTTPRaftRejectsWrongSourceGroup(t *testing.T) {
	checkHTTPRaftConfiguration(t, func(configs []node.Config) {
		for i := range configs {
			configs[i].Replication = replication.Config{SourceRegion: "master", SourceGroupID: "master-0"}
		}
		configs[2].Replication.SourceGroupID = "previous-master-0"
		configs[3].Replication.SourceGroupID = "previous-master-0"
	})
}

// The third voter and first learner are incompatible. The remaining peers
// must elect a leader and accept the second learner with the same operation ID.
func checkHTTPRaftConfiguration(t *testing.T, configure func([]node.Config)) {
	t.Helper()
	ctx := t.Context()
	var peers []node.Peer
	var configs []node.Config
	for i := 1; i <= 5; i++ {
		g, r := storageListen(t), storageListen(t)
		p := node.Peer{ID: uint64(i), NodeID: fmt.Sprintf("peer-%d", i), ClientAddr: g.Addr().String(), RaftURL: "http://" + r.Addr().String() + "/raft"}
		peers = append(peers, p)
		configs = append(configs, node.Config{
			NodeID: p.NodeID, PeerID: p.ID, Region: "a", GroupID: "config-check", BucketRouting: true,
			GRPCListener: g, RaftListener: r, Join: i > 3, TickInterval: 10 * time.Millisecond,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
	}
	configure(configs)
	var nodes []*node.Node
	for i, cfg := range configs {
		cfg.Peers = peers[:3]
		if cfg.Join {
			cfg.Peers = append(peers[:3:3], peers[i])
		}
		nodes = append(nodes, startMembershipNode(t, ctx, cfg))
	}
	var leader *node.Node
	eventually(t, "compatible quorum and joining processes", func() bool {
		for _, n := range nodes {
			if !n.Status().Running {
				return false
			}
		}
		for _, n := range nodes[:2] {
			if s := n.Status(); s.Ready && s.Role == "StateLeader" {
				leader = n
			}
		}
		return leader != nil
	})
	add := func(i int) (*shardraft.MembershipResult, error) {
		p := peers[i]
		return leader.AddLearner(ctx, "join", shardraft.Peer{ID: p.ID, NodeID: p.NodeID, Address: p.ClientAddr, RaftAddress: p.RaftURL})
	}
	index := leader.Membership().Index
	if _, err := add(3); status.Code(err) != codes.FailedPrecondition || leader.Membership().Index != index {
		t.Fatalf("incompatible learner: %v, membership %+v", err, leader.Membership())
	}
	joined, err := add(4)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "compatible learner caught up", func() bool {
		return nodes[4].Status().IsLearner && nodes[4].Status().AppliedIndex >= joined.ChangeIndex
	})
	if s := nodes[2].Status(); s.Ready || s.LeaderID != 0 || s.AppliedIndex >= joined.ChangeIndex {
		t.Fatalf("incompatible voter participated in Raft: %+v", s)
	}
	nodes[4].Close()
	if retry, err := add(4); err != nil || retry.ChangeIndex != joined.ChangeIndex {
		t.Fatalf("retry contacted a stopped learner: %v, %v", retry, err)
	}
}

func TestRaftStoreRejectsOversizedKey(t *testing.T) {
	backend, err := store.New(store.Config{MaxBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	fsm := sharding.NewMachine(backend, &spb.Group{GroupId: "r/s0/test", Region: "r", MasterRegion: "r", ShardId: "0"}, 0, nil)
	empty, err := fsm.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	// Keys count towards Store capacity, including the first key. JSON
	// escaping must not make a valid key exceed the startup reservation.
	got, err := fsm.Put(t.Context(), &pb.PutRequest{Key: strings.Repeat("\x00", 16<<10)})
	if err != nil || got.GetStatus() != pb.PutStatus_PUT_STATUS_TOO_LARGE || backend.Stats().Keys != 0 {
		t.Fatalf("oversized key: %v %v", got, err)
	}
	maxKey := (16 << 10) - store.SingleVersionBytes("", []byte("ok"))
	got, err = fsm.Put(t.Context(), &pb.PutRequest{Key: strings.Repeat("\x00", int(maxKey)), Data: []byte("ok")})
	if err != nil || got.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatalf("bounded key: %v %v", got, err)
	}
	data, err := fsm.Checkpoint()
	if err != nil || int64(len(data)-len(empty)) > backend.MaxBucketCheckpointBytes() {
		t.Fatalf("checkpoint expansion: %d %v", len(data), err)
	}
}
