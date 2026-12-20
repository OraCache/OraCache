package gateway_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/partition"
)

type configClientFunc func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error)

func (f configClientFunc) GetConfig(ctx context.Context, in *controlplanev1.GetConfigRequest, _ ...grpc.CallOption) (*controlplanev1.GetConfigResponse, error) {
	return f(ctx, in)
}

func newRouter(t *testing.T) *gateway.Router {
	t.Helper()
	router, err := gateway.NewRouter("eu")
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	return router
}

func fullResponse(revision uint64) *controlplanev1.GetConfigResponse {
	return &controlplanev1.GetConfigResponse{
		Revision: revision,
		Config:   cpconfigtest.Config(revision).ToProto(),
	}
}

func shardView(owner string, epoch uint64) (*cpconfig.Config, *spb.Topology) {
	cfg := cpconfigtest.ConfigWithCount(1, 2)
	for i := range cfg.Partitions {
		p := &cfg.Partitions[i]
		p.GroupID = fmt.Sprint(p.Region, p.PartitionID)
	}
	top := &spb.Topology{Revision: 1, MasterRegion: "eu", Current: map[string]*spb.RegionMap{"us": {}, "eu": {}}}
	for range partition.DefaultCount {
		top.Target = append(top.Target, owner)
		for region, current := range top.Current {
			current.Buckets = append(current.Buckets, &spb.Route{ShardId: owner, GroupId: region + owner, Epoch: epoch})
		}
	}
	return cfg, top
}

func cutoverView(region string, bucket uint32) (*cpconfig.Config, *spb.Topology) {
	cfg, top := shardView("1", 2)
	top.Revision = 10
	top.LastOperationByShard = map[string]string{"0": "op-2", "1": "op-1"}
	top.Current[region].Buckets[bucket] = &spb.Route{ShardId: "0", GroupId: region + "0", Epoch: 1}
	return cfg, top
}

type fallbackReader struct {
	pb.CacheGatewayClient
	route spb.Route
}

func (r *fallbackReader) Get(ctx context.Context, _ *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	values := md.Get("oracache-route-bin")
	if len(values) != 1 {
		return nil, errors.New("missing route")
	}
	return &pb.GetResponse{}, proto.Unmarshal([]byte(values[0]), &r.route)
}

func TestLaggedBucketReadsUseMasterEpochDuringTransfer(t *testing.T) {
	const key = "transferring"
	cfg, top := cutoverView("us", partition.Of(key, partition.DefaultCount))
	router, err := gateway.NewRouter("us")
	if err != nil {
		t.Fatal(err)
	}
	reader := &fallbackReader{}
	var addr string
	f := &gateway.Forwarder{Router: router, Dial: func(a string) (pb.CacheGatewayClient, error) { addr = a; return reader, nil }}
	for _, paused := range []bool{true, false} {
		for i := range cfg.Partitions {
			p := &cfg.Partitions[i]
			if p.GroupID == "us1" {
				p.ReplicationReadObserved, p.ReplicationReadPaused, p.Readable = true, paused, !paused
			}
		}
		if err := router.ApplyTopology(cfg, top); err != nil {
			t.Fatal(err)
		}
		res, err := f.Get(t.Context(), &pb.GetRequest{Key: key})
		region := "us"
		if paused {
			region = "eu"
		}
		want := top.Current[region].Buckets[partition.Of(key, partition.DefaultCount)]
		if err != nil || res.GetServedBy().GetRegion() != region || !proto.Equal(want, &reader.route) {
			t.Fatalf("paused=%t addr=%s got %v route %v err %v", paused, addr, res, &reader.route, err)
		}
	}
}

func beforeLastCutover(t *testing.T, region string, bucket uint32) (*gateway.Router, func()) {
	t.Helper()
	router := newRouter(t)
	cfg, top := cutoverView(region, bucket)
	client := configClientFunc(func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		return &controlplanev1.GetConfigResponse{Revision: 1, Config: cfg.ToProto(), Topology: top}, nil
	})
	poller := gateway.NewPoller(client, router, "gw-eu")
	if err := poller.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	return router, func() {
		t.Helper()
		top = proto.Clone(top).(*spb.Topology)
		top.Revision++
		top.Current[region].Buckets[bucket] = &spb.Route{ShardId: "1", GroupId: region + "1", Epoch: 2}
		if err := poller.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPollerRetiresRoutesOnlyAfterLastRegionSwitches(t *testing.T) {
	router, finish := beforeLastCutover(t, "us", 0)
	if routes := router.Routes(); len(routes.ReadRoutes) != 2 || routes.TopologyRevision != 10 {
		t.Fatal("donor retired before the final cutover")
	}
	finish()
	routes := router.Routes()
	if routes.Revision != 1 || routes.TopologyRevision != 11 || routes.RetiredCount != 1 ||
		routes.MissingReads() != 0 || routes.MissingWrites() != 0 ||
		routes.ReadRoutes[0].NodeID != "" || routes.WriteRoutes[0].NodeID != "" {
		t.Fatalf("unexpected routes after removal: %+v", routes)
	}
}

func TestMissingRoutesFollowRegionalBucketOwners(t *testing.T) {
	cfg, top := shardView("0", 1)
	for i := range cfg.Partitions {
		p := &cfg.Partitions[i]
		if p.PartitionID == 1 {
			p.Ready, p.Readable, p.Writable, p.ReadyReplicaNodeIDs = false, false, false, nil
		}
	}
	router, err := gateway.NewRouter("us")
	if err != nil {
		t.Fatal(err)
	}
	client := configClientFunc(func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		return &controlplanev1.GetConfigResponse{Revision: 1, Config: cfg.ToProto(), Topology: proto.Clone(top).(*spb.Topology)}, nil
	})
	poller := gateway.NewPoller(client, router, "gw-us")
	check := func(read, write int) {
		t.Helper()
		if err := poller.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		got := router.Routes()
		if got.MissingReads() != read || got.MissingWrites() != write {
			t.Fatalf("missing reads/writes = %d/%d, want %d/%d", got.MissingReads(), got.MissingWrites(), read, write)
		}
	}
	check(0, 0) // shard 1 is prepared but offline
	for _, region := range []string{"eu", "us"} {
		top.Revision++
		for i := range 2 {
			top.Target[i] = "1"
			top.Current[region].Buckets[i] = &spb.Route{ShardId: "1", GroupId: region + "1", Epoch: 2}
		}
		if region == "eu" {
			check(0, 1)
			// The same two buckets now need the offline master for reads,
			// although the local owner is still the healthy shard 0.
			for i := range cfg.Partitions {
				p := &cfg.Partitions[i]
				if p.GroupID == "us1" {
					p.ReplicationReadObserved, p.ReplicationReadPaused = true, true
				}
			}
			check(1, 1)
			if _, err := router.GetLeaderForKey("1187"); !errors.Is(err, gateway.ErrNoLeader) {
				t.Fatalf("bucket 0 must follow the missing master: %v", err)
			}
		}
	}
	check(1, 1)
}

func TestEmptyBatchAfterRemovingInitialShard(t *testing.T) {
	router, finish := beforeLastCutover(t, "us", 0)
	finish()
	f := &gateway.Forwarder{Router: router, Dial: func(addr string) (pb.CacheGatewayClient, error) {
		t.Fatalf("empty batch dialed %s", addr)
		return nil, nil
	}}
	if got, err := f.BatchGet(t.Context(), &pb.BatchGetRequest{}); err != nil || got == nil || len(got.Items) != 0 {
		t.Fatalf("BatchGet: %v, %v", got, err)
	}
	if got, err := f.BatchPut(t.Context(), &pb.BatchPutRequest{}); err != nil || got == nil || len(got.Items) != 0 {
		t.Fatalf("BatchPut: %v, %v", got, err)
	}
}

func TestServedBySurvivesRouteRetirement(t *testing.T) {
	const key = "k"
	router, finish := beforeLastCutover(t, "eu", partition.Of(key, partition.DefaultCount))
	old := router.Routes().ReadRoutes[0]
	node := &fakeNode{rev: 42}
	f := &gateway.Forwarder{Router: router, Dial: func(addr string) (pb.CacheGatewayClient, error) {
		if addr != old.Address {
			t.Fatalf("unexpected address %s", addr)
		}
		finish()
		return node, nil
	}}
	got, err := f.Get(t.Context(), &pb.GetRequest{Key: key})
	by := got.GetServedBy()
	if err != nil || node.calls != 1 || got.GetRev() != 42 || by.GetInstance() != old.NodeID || by.GetRegion() != old.Region {
		t.Fatalf("response %v, %v, calls %d, want %+v", got, err, node.calls, old)
	}
}

func TestForwarderRetiredRouteDuringPut(t *testing.T) {
	const key = "k"
	for _, tc := range []struct {
		name  string
		err   error
		retry bool
	}{
		{"not leader", notLeader(t, ""), true},
		{"stale route", status.Error(codes.FailedPrecondition, "STALE_ROUTE"), true},
		{"switching", status.Error(codes.FailedPrecondition, "BUCKET_SWITCHING"), true},
		{"unknown outcome", status.Error(codes.Unavailable, "lost reply"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, finish := beforeLastCutover(t, "eu", partition.Of(key, partition.DefaultCount))
			oldAddr := router.Routes().WriteRoutes[0].Address
			old, next := &fakeNode{err: tc.err}, &fakeNode{rev: 42}
			f := &gateway.Forwarder{Router: router, Backoff: time.Millisecond,
				Dial: func(addr string) (pb.CacheGatewayClient, error) {
					if addr == oldAddr {
						finish() // map advances while the first RPC is in flight
						return old, nil
					}
					return next, nil
				}}
			got, err := f.Put(t.Context(), &pb.PutRequest{Key: key})
			if old.calls != 1 {
				t.Fatalf("old owner received %d calls", old.calls)
			}
			if tc.retry {
				if err != nil || got.GetRev() != 42 || next.calls != 1 {
					t.Fatalf("new owner received %d calls, result %v %v", next.calls, got, err)
				}
			} else if err != tc.err || next.calls != 0 {
				t.Fatalf("ambiguous write replayed or hidden: %d calls, %v", next.calls, err)
			}
		})
	}
}

func TestForwarderWaitsForReopenedBucket(t *testing.T) {
	const key = "k"
	router, _ := beforeLastCutover(t, "eu", partition.Of(key, partition.DefaultCount))
	for _, resume := range []bool{false, true} {
		node := &fakeNode{err: status.Error(codes.FailedPrecondition, "BUCKET_SWITCHING"), rev: 42}
		f := &gateway.Forwarder{
			Router: router,
			Dial:   func(string) (pb.CacheGatewayClient, error) { return node, nil },
			OnRouteChange: func() {
				if resume {
					node.err = nil // RESUME leaves the owner and epoch unchanged.
				}
			},
		}
		if !resume {
			f.Timeout = 5 * time.Millisecond
		}
		got, err := f.Put(t.Context(), &pb.PutRequest{Key: key})
		if resume && (err != nil || got.GetRev() != 42 || node.calls != 2) {
			t.Fatalf("resume: %v, %v, calls=%d", got, err, node.calls)
		}
		if !resume && (status.Code(err) != codes.DeadlineExceeded || node.calls != 1) {
			t.Fatalf("deadline: %v, calls=%d", err, node.calls)
		}
	}
}

func TestPollerAppliesFullSnapshotAndSendsContractFields(t *testing.T) {
	t.Parallel()
	router := newRouter(t)
	var gotReq *controlplanev1.GetConfigRequest
	client := configClientFunc(func(_ context.Context, req *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		gotReq = req
		return fullResponse(4), nil
	})
	poller := gateway.NewPoller(client, router, "gw-eu-1")
	if err := poller.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if router.Revision() != 4 {
		t.Fatalf("revision = %d, want 4", router.Revision())
	}
	if gotReq.GetNodeId() != "gw-eu-1" || gotReq.GetKnownRevision() != 0 ||
		gotReq.GetKind() != controlplanev1.AgentKind_AGENT_KIND_GATEWAY {
		t.Fatalf("request = %+v", gotReq)
	}
	leader, err := router.GetLeaderForKey("key")
	if err != nil || leader.Region != "eu" {
		t.Fatalf("route after refresh = %+v, %v", leader, err)
	}
}

func TestPollerKeepsLastKnownGoodOnEqualRevision(t *testing.T) {
	t.Parallel()
	router := newRouter(t)
	if err := router.Apply(cpconfigtest.Config(3)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	client := configClientFunc(func(_ context.Context, req *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		if req.GetKnownRevision() != 3 {
			t.Fatalf("known revision = %d, want 3", req.GetKnownRevision())
		}
		return &controlplanev1.GetConfigResponse{Revision: 3}, nil
	})
	poller := gateway.NewPoller(client, router, "gw-eu-1")
	if err := poller.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if router.Revision() != 3 {
		t.Fatalf("revision = %d, want 3", router.Revision())
	}
}

func TestPollerErrorsPreserveRoutingMap(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		response *controlplanev1.GetConfigResponse
		err      error
	}{
		{name: "client_error", err: errors.New("unavailable")},
		{name: "nil_response"},
		{name: "stale_response", response: &controlplanev1.GetConfigResponse{Revision: 1}},
		{name: "new_revision_without_config", response: &controlplanev1.GetConfigResponse{Revision: 3}},
		{name: "revision_mismatch", response: func() *controlplanev1.GetConfigResponse {
			r := fullResponse(3)
			r.Config.Revision = 2
			return r
		}()},
		{name: "invalid_config", response: func() *controlplanev1.GetConfigResponse {
			cfg := cpconfigtest.Config(3)
			cfg.Regions[0].Role = cpconfig.RegionRoleUnspecified
			return &controlplanev1.GetConfigResponse{Revision: 3, Config: cfg.ToProto()}
		}()},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			router := newRouter(t)
			if err := router.Apply(cpconfigtest.Config(2)); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			client := configClientFunc(func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
				return tt.response, tt.err
			})
			poller := gateway.NewPoller(client, router, "gw-eu-1")
			if err := poller.Refresh(context.Background()); err == nil {
				t.Fatal("Refresh succeeded, want error")
			}
			if router.Revision() != 2 {
				t.Fatalf("routing map changed to revision %d", router.Revision())
			}
		})
	}
}

func TestPollerRejectsMissingDependencies(t *testing.T) {
	t.Parallel()
	router := newRouter(t)
	client := configClientFunc(func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		return &controlplanev1.GetConfigResponse{}, nil
	})
	if err := (&gateway.Poller{}).Refresh(context.Background()); err == nil {
		t.Fatal("nil client Refresh succeeded")
	}
	if err := (&gateway.Poller{Client: client}).Refresh(context.Background()); err == nil {
		t.Fatal("nil router Refresh succeeded")
	}
	if err := (&gateway.Poller{Client: client, Router: router}).Refresh(context.Background()); err == nil {
		t.Fatal("empty node id Refresh succeeded")
	}
}

func TestPollerRunStopsWithContext(t *testing.T) {
	t.Parallel()
	router := newRouter(t)
	if err := router.Apply(cpconfigtest.Config(1)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	var calls atomic.Int32
	first := make(chan struct{}, 1)
	client := configClientFunc(func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		if calls.Add(1) == 1 {
			first <- struct{}{}
		}
		return &controlplanev1.GetConfigResponse{Revision: 1}, nil
	})
	poller := gateway.NewPoller(client, router, "gw-eu-1")
	poller.Interval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- poller.Run(ctx) }()
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("poller did not perform the initial refresh")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
}

func TestPollerRunSurvivesRefreshErrors(t *testing.T) {
	t.Parallel()
	router := newRouter(t)
	if err := router.Apply(cpconfigtest.Config(1)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	var calls atomic.Int32
	first := make(chan struct{}, 1)
	client := configClientFunc(func(context.Context, *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		if calls.Add(1) == 1 {
			first <- struct{}{}
		}
		return nil, errors.New("cp unavailable")
	})
	poller := gateway.NewPoller(client, router, "gw-eu-1")
	poller.Interval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- poller.Run(ctx) }()
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("poller did not attempt the initial refresh")
	}
	if router.Revision() != 1 {
		t.Fatalf("routing map changed to revision %d", router.Revision())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
}

func TestPollerAppliesSameRevisionLiveView(t *testing.T) {
	t.Parallel()
	router := newRouter(t)
	if err := router.Apply(cpconfigtest.Config(1)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	view := cpconfigtest.Config(1)
	view.Nodes[0].State = cpconfig.NodeStateDead // eu-1
	client := configClientFunc(func(_ context.Context, req *controlplanev1.GetConfigRequest) (*controlplanev1.GetConfigResponse, error) {
		if req.GetKnownRevision() != 1 {
			t.Fatalf("known revision = %d, want 1", req.GetKnownRevision())
		}
		return &controlplanev1.GetConfigResponse{Revision: 1, Config: view.ToProto()}, nil
	})
	poller := gateway.NewPoller(client, router, "gw-eu-1")
	if err := poller.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if _, err := router.GetLeader(0); !errors.Is(err, gateway.ErrNoLeader) {
		t.Fatalf("GetLeader(0) error = %v, want ErrNoLeader", err)
	}
	if router.Revision() != 1 {
		t.Fatalf("revision = %d, want 1", router.Revision())
	}
}
