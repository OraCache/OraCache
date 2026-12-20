package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/warmup"
)

const gateTestGeneration = "cold-import-2026"

func TestWarmupGateRequiresCurrentCommittedReadyVotersInEveryGroup(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		change func(*cpconfig.Config)
	}{
		{"wrong generation in desired placement", func(cfg *cpconfig.Config) { cfg.Partitions[3].GroupID = "old" }},
		{"missing applied membership", func(cfg *cpconfig.Config) { cfg.Memberships = cfg.Memberships[:3] }},
		{"unconfirmed membership", func(cfg *cpconfig.Config) { cfg.Memberships[3].Confirmed = false }},
		{"joint membership", func(cfg *cpconfig.Config) { cfg.Memberships[3].Joint = true }},
		{"old term membership", func(cfg *cpconfig.Config) { cfg.Memberships[3].Term-- }},
		{"leader conflict", func(cfg *cpconfig.Config) { cfg.Partitions[3].LeaderConflict = true }},
		{"bootstrap voter only", func(cfg *cpconfig.Config) { cfg.Partitions[3].ReadyReplicaNodeIDs = []string{"us-2"} }},
		{"duplicate ready voter", func(cfg *cpconfig.Config) { cfg.Partitions[3].ReadyReplicaNodeIDs = []string{"us-2", "us-2"} }},
		{"learner cannot satisfy target", func(cfg *cpconfig.Config) {
			cfg.Memberships[3].Members[1].Voter = false
			cfg.Memberships[3].Members[1].Learner = true
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := warmupGateTestView(t)
			tc.change(cfg)
			if err := checkWarmupView(cfg, gateTestGeneration, 2, 2); err == nil {
				t.Fatalf("admitted %s in the last Partition of the slave region", tc.name)
			}
		})
	}
	if err := checkWarmupView(warmupGateTestView(t), gateTestGeneration, 2, 2); err != nil {
		t.Fatalf("complete warmup view was rejected: %v", err)
	}
}

func TestWarmupGateRejectsDifferentPartitionCount(t *testing.T) {
	t.Parallel()
	cfg := warmupGateTestView(t)
	if err := checkWarmupView(cfg, gateTestGeneration, cfg.PartitionCount*2, 2); err == nil {
		t.Fatal("admitted a manifest covering more Partitions than the Control Plane config")
	}
}

func TestWarmupGateChecksCurrentOwnersAfterRemoval(t *testing.T) {
	cfg := warmupGateTestView(t)
	top := &spb.Topology{InitialShards: 1, Current: map[string]*spb.RegionMap{}}
	for i := range cfg.Partitions {
		p := &cfg.Partitions[i]
		if p.PartitionID == 0 {
			p.Ready = false // original warmup group has retired
			continue
		}
		p.GroupID = p.Region + "1"
		cfg.Memberships[i].GroupID = p.GroupID
		top.Current[p.Region] = &spb.RegionMap{Buckets: []*spb.Route{{GroupId: p.GroupID}}}
	}
	if err := checkWarmupTopology(cfg, top, gateTestGeneration, 1, 2); err != nil {
		t.Fatal(err)
	}
	cfg.Partitions[2].Ready = false
	if err := checkWarmupTopology(cfg, top, gateTestGeneration, 1, 2); err == nil {
		t.Fatal("accepted unavailable current owner")
	}
}

func TestClientListenerWithoutWarmupOpensBeforeControlPlaneIsAvailable(t *testing.T) {
	t.Parallel()
	listener, err := openClientListener(t.Context(), "127.0.0.1:0", nil, warmup.Manifest{}, 0)
	if err != nil {
		t.Fatalf("open client listener without a warmup manifest: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
}

func TestWarmupGateLeavesClientAddressUnboundWhileWaitingForControlPlane(t *testing.T) {
	t.Parallel()
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := warmupGateTestClient(func(callCtx context.Context, _ *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		cancel()
		return nil, callCtx.Err()
	})
	poller := gateway.NewPoller(client, testRouter(t, "eu"), "warmup-gateway")
	listener, err := openClientListener(ctx, occupied.Addr().String(), poller, warmup.Manifest{Generation: gateTestGeneration, PartitionCount: 2}, 2)
	if listener != nil {
		defer listener.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("client listen returned %v, want the gate's cancellation before binding the occupied address", err)
	}
}

func TestWarmupGateRetriesEmptyAndIncompleteViewsBeforeListening(t *testing.T) {
	t.Parallel()
	cfg := warmupGateTestView(t)
	incomplete := cfg.Clone()
	incomplete.Memberships[3].Confirmed = false
	responses := []*controlplanev1.GetConfigResponse{
		nil,
		{},
		{Revision: cfg.Revision + 1, Config: cfg.ToProto()},
		{Revision: incomplete.Revision, Config: incomplete.ToProto()},
		{Revision: cfg.Revision, Config: cfg.ToProto()},
	}
	calls := 0
	const rpcTimeout = 100 * time.Millisecond
	client := warmupGateTestClient(func(ctx context.Context, req *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		if req.GetKind() != controlplanev1.AgentKind_AGENT_KIND_GATEWAY || req.GetKnownRevision() != 0 {
			t.Fatalf("warmup needs a complete current Gateway live view, got %v", req)
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > rpcTimeout {
			t.Fatalf("warmup CP call has no deadline within %s", rpcTimeout)
		}
		if calls >= len(responses) {
			t.Fatal("warmup rejected the final ready Control Plane response")
		}
		resp := responses[calls]
		calls++
		return resp, nil
	})
	poller := gateway.NewPoller(client, testRouter(t, "eu"), "warmup-gateway")
	poller.Interval = time.Millisecond
	poller.RPCTimeout = rpcTimeout
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	listener, err := openClientListener(ctx, "127.0.0.1:0", poller, warmup.Manifest{Generation: gateTestGeneration, PartitionCount: 2}, 2)
	if err != nil {
		t.Fatalf("open client listener: %v", err)
	}
	defer listener.Close()
	if calls != len(responses) {
		t.Fatalf("client address bound after %d CP responses, want %d", calls, len(responses))
	}
	routes := poller.Router.Routes()
	if routes.Revision != cfg.Revision || routes.MissingReads() != 0 || routes.MissingWrites() != 0 {
		t.Fatalf("client listener opened without the final ready routing view: %+v", routes)
	}
}

type warmupGateTestClient func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error)

func (c warmupGateTestClient) GetConfig(ctx context.Context, req *controlplanev1.GetConfigRequest, _ ...grpc.CallOption) (*controlplanev1.GetConfigResponse, error) {
	return c(ctx, req)
}

func warmupGateTestView(t *testing.T) *cpconfig.Config {
	t.Helper()
	cfg := cpconfigtest.ConfigWithCount(1, 2)
	for i := range cfg.Partitions {
		a := &cfg.Partitions[i]
		a.Writable = a.Region == cfg.MasterRegion()
		a.GroupID = warmup.GroupID(gateTestGeneration, a.Region, a.PartitionID)
		a.ObservedTerm = 3
		a.ReadyReplicaNodeIDs = append([]string(nil), a.ReplicaNodeIDs...)
		m := cpconfig.GroupMembership{
			GroupID: a.GroupID, Region: a.Region, PartitionID: a.PartitionID,
			Term: a.ObservedTerm, Index: 2, ReporterID: 1, Confirmed: true,
		}
		for j, id := range a.ReplicaNodeIDs {
			node, _ := cfg.NodeByID(id)
			m.Members = append(m.Members, cpconfig.GroupMember{
				PeerID: uint64(j + 1), NodeID: id, Address: node.Address, RaftAddress: "http://" + node.Address + "/raft", Voter: true,
			})
		}
		cfg.Memberships = append(cfg.Memberships, m)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("invalid test config: %v", err)
	}
	return cfg
}
