package cpapi_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/statestore"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type mutableClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *mutableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mutableClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func testServer(t *testing.T, now time.Time) (*cpapi.Server, *statestore.MemoryStore) {
	t.Helper()
	store := statestore.NewMemory()
	return cpapi.New(store, cpapi.WithClock(fixedClock{now: now})), store
}

func validHeartbeat() *controlplanev1.HeartbeatRequest {
	return &controlplanev1.HeartbeatRequest{
		NodeId:   "eu-1",
		Region:   "eu",
		Instance: "node-eu-1",
		SentAt:   timestamppb.New(time.Unix(100, 0).UTC()),
		Partitions: []*controlplanev1.PartitionStatus{
			{
				PartitionId:  0,
				Role:         controlplanev1.RaftRole_RAFT_ROLE_LEADER,
				Term:         7,
				CommitIndex:  10,
				AppliedIndex: 10,
				LeaderId:     "eu-1",
				Ready:        true,
			},
			{
				PartitionId: 1,
				Role:        controlplanev1.RaftRole_RAFT_ROLE_FOLLOWER,
				Term:        7,
				LeaderId:    "eu-2",
				Ready:       true,
			},
		},
		Resources: &controlplanev1.NodeResources{CpuMillis: 4000, MemoryBytes: 1 << 30, DiskFreeBytes: 1 << 40},
	}
}

func TestHeartbeatAgeMetrics(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	clock := &mutableClock{now: time.Unix(1000, 0)}
	store := statestore.NewMemory()
	srv := cpapi.New(store, cpapi.WithClock(clock), cpapi.WithNodeTTL(10*time.Second))
	handler := srv.Metrics().Handler()
	assertAge := func(want ...float64) {
		t.Helper()
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("metrics status = %d, body = %s", recorder.Code, recorder.Body)
		}
		parser := expfmt.NewTextParser(model.LegacyValidation)
		families, err := parser.TextToMetricFamilies(recorder.Body)
		if err != nil {
			t.Fatalf("parse metrics: %v", err)
		}
		samples := families["oracache_cp_heartbeat_age_seconds"].GetMetric()
		if len(samples) != len(want) {
			t.Fatalf("heartbeat age samples = %v, want %d sample(s)", samples, len(want))
		}
		for i, sample := range samples {
			labels := make(map[string]string)
			for _, pair := range sample.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if len(labels) != 2 || labels["node_id"] != "eu-extra" || labels["region"] != "eu" ||
				sample.GetGauge() == nil || sample.GetGauge().GetValue() != want[i] {
				t.Fatalf("heartbeat age sample = %v, want eu/eu-extra age %g", sample, want[i])
			}
		}
	}
	beat := func(nodeID, region string) {
		t.Helper()
		req := validHeartbeat()
		req.NodeId, req.Region = nodeID, region
		if _, err := srv.ReportHeartbeat(ctx, req); err != nil {
			t.Fatalf("ReportHeartbeat: %v", err)
		}
	}
	cfg := cpconfigtest.Config(1)
	cfg.Nodes = append(cfg.Nodes, cpconfig.Node{ID: "eu-extra", Region: "eu", Address: "10.0.0.3:7000"})
	if err := store.ApplyConfig(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	assertAge()
	beat("unknown", "eu")
	beat("eu-extra", "us")
	assertAge()
	beat("eu-extra", "eu")
	assertAge(0)
	clock.Advance(1500 * time.Millisecond)
	assertAge(1.5)
	clock.Advance(10 * time.Second)
	beat("eu-extra", "us")
	cfg.Revision = 2
	if err := store.ApplyConfig(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	assertAge(11.5)
	beat("eu-extra", "eu")
	clock.Advance(250 * time.Millisecond)
	assertAge(0.25)
	if err := store.ApplyConfig(ctx, cpconfigtest.Config(3)); err != nil {
		t.Fatal(err)
	}
	assertAge()
}

func TestReportHeartbeatUsesServerReceiptTime(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)
	srv, store := testServer(t, now)
	req := validHeartbeat()
	// Часы клиента, ушедшие далеко в будущее, не должны влиять на liveness.
	req.SentAt = timestamppb.New(now.Add(24 * time.Hour))

	resp, err := srv.ReportHeartbeat(context.Background(), req)
	if err != nil {
		t.Fatalf("ReportHeartbeat: %v", err)
	}
	if !resp.GetAccepted() {
		t.Fatal("heartbeat not accepted")
	}
	if resp.GetConfigRevision() != 0 {
		t.Fatalf("config revision = %d, want 0", resp.GetConfigRevision())
	}
	if want := uint32(cpapi.DefaultHeartbeatInterval / time.Millisecond); resp.GetNextHeartbeatAfterMs() != want {
		t.Fatalf("next heartbeat = %d, want %d", resp.GetNextHeartbeatAfterMs(), want)
	}

	hb, ok, err := store.Heartbeat(context.Background(), "eu-1")
	if err != nil || !ok {
		t.Fatalf("stored heartbeat = %+v, %v, %v", hb, ok, err)
	}
	if !hb.ReceivedAt.Equal(now) {
		t.Fatalf("ReceivedAt = %v, want %v", hb.ReceivedAt, now)
	}
	if !hb.SentAt.Equal(now.Add(24 * time.Hour)) {
		t.Fatalf("SentAt = %v, want diagnostics value", hb.SentAt)
	}
	if len(hb.Partitions) != 2 || hb.Partitions[0].Role != statestore.RaftRoleLeader {
		t.Fatalf("partitions = %+v", hb.Partitions)
	}
	if hb.Resources.MemoryBytes != 1<<30 {
		t.Fatalf("resources = %+v", hb.Resources)
	}
}

func TestReportHeartbeatUsesConfiguredInterval(t *testing.T) {
	t.Parallel()
	store := statestore.NewMemory()
	srv := cpapi.New(store, cpapi.WithClock(fixedClock{now: time.Unix(1000, 0)}), cpapi.WithHeartbeatInterval(25*time.Millisecond))
	resp, err := srv.ReportHeartbeat(context.Background(), validHeartbeat())
	if err != nil {
		t.Fatalf("ReportHeartbeat: %v", err)
	}
	if resp.GetNextHeartbeatAfterMs() != 25 {
		t.Fatalf("next heartbeat = %d, want 25", resp.GetNextHeartbeatAfterMs())
	}
}

func TestReportHeartbeatReturnsCurrentRevision(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0).UTC()
	srv, store := testServer(t, now)
	if err := store.ApplyConfig(context.Background(), cpconfigtest.Config(5)); err != nil {
		t.Fatalf("ApplyConfig: %v", err)
	}
	resp, err := srv.ReportHeartbeat(context.Background(), validHeartbeat())
	if err != nil {
		t.Fatalf("ReportHeartbeat: %v", err)
	}
	if resp.GetConfigRevision() != 5 {
		t.Fatalf("config revision = %d, want 5", resp.GetConfigRevision())
	}
}

func TestReportHeartbeatValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*controlplanev1.HeartbeatRequest)
	}{
		{name: "nil", mutate: nil},
		{name: "empty_node", mutate: func(r *controlplanev1.HeartbeatRequest) { r.NodeId = "" }},
		{name: "long_node", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.NodeId = string(make([]byte, cpapi.MaxIDBytes+1))
		}},
		{name: "empty_region", mutate: func(r *controlplanev1.HeartbeatRequest) { r.Region = "" }},
		{name: "long_instance", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.Instance = string(make([]byte, cpapi.MaxIDBytes+1))
		}},
		{name: "nil_partition", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.Partitions = append(r.Partitions, nil)
		}},
		{name: "partition_out_of_range", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.Partitions[0].PartitionId = cpconfig.DefaultPartitionCount
		}},
		{name: "duplicate_partition", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.Partitions[1].PartitionId = r.Partitions[0].PartitionId
		}},
		{name: "unknown_role", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.Partitions[0].Role = controlplanev1.RaftRole(99)
		}},
		{name: "long_last_error", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.Partitions[0].LastError = string(make([]byte, cpapi.MaxLastErrorBytes+1))
		}},
		{name: "too_many_partitions", mutate: func(r *controlplanev1.HeartbeatRequest) {
			r.Partitions = make([]*controlplanev1.PartitionStatus, cpconfig.DefaultPartitionCount+1)
			for i := range r.Partitions {
				r.Partitions[i] = &controlplanev1.PartitionStatus{PartitionId: uint32(i)}
			}
		}},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv, _ := testServer(t, time.Unix(1000, 0))
			req := validHeartbeat()
			if tt.mutate == nil {
				req = nil
			} else {
				tt.mutate(req)
			}
			_, err := srv.ReportHeartbeat(context.Background(), req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
			}
		})
	}
}

func TestGetConfigValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		req  *controlplanev1.GetConfigRequest
		code codes.Code
	}{
		{name: "nil", req: nil, code: codes.InvalidArgument},
		{name: "empty_node", req: &controlplanev1.GetConfigRequest{Kind: controlplanev1.AgentKind_AGENT_KIND_GATEWAY}, code: codes.InvalidArgument},
		{name: "missing_kind", req: &controlplanev1.GetConfigRequest{NodeId: "gw-1"}, code: codes.InvalidArgument},
		{name: "unknown_kind", req: &controlplanev1.GetConfigRequest{NodeId: "gw-1", Kind: controlplanev1.AgentKind(99)}, code: codes.InvalidArgument},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv, _ := testServer(t, time.Unix(1000, 0))
			_, err := srv.GetConfig(context.Background(), tt.req)
			if status.Code(err) != tt.code {
				t.Fatalf("code = %v, want %v (err=%v)", status.Code(err), tt.code, err)
			}
		})
	}
}

func TestGetConfigEmptyStore(t *testing.T) {
	t.Parallel()
	srv, _ := testServer(t, time.Unix(1000, 0))
	req := &controlplanev1.GetConfigRequest{
		NodeId:        "gw-1",
		KnownRevision: 0,
		Kind:          controlplanev1.AgentKind_AGENT_KIND_GATEWAY,
	}
	resp, err := srv.GetConfig(context.Background(), req)
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	if resp.GetRevision() != 0 || resp.GetConfig() != nil {
		t.Fatalf("response = %+v, want empty revision 0", resp)
	}

	req.KnownRevision = 1
	if _, err := srv.GetConfig(context.Background(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("known-ahead code = %v, want FailedPrecondition", status.Code(err))
	}
}

func TestGetConfigGatewayReturnsLiveViewAtSameRevision(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0).UTC()
	clock := &mutableClock{now: now.Add(-cpapi.DefaultNodeTTL)}
	store := statestore.NewMemory()
	srv := cpapi.New(store, cpapi.WithClock(clock))
	clock.Advance(cpapi.DefaultNodeTTL)
	if err := store.ApplyConfig(context.Background(), cpconfigtest.Config(3)); err != nil {
		t.Fatalf("ApplyConfig: %v", err)
	}
	if _, err := store.UpsertHeartbeat(context.Background(), statestore.Heartbeat{
		NodeID: "eu-1", Region: "eu", ReceivedAt: now,
		Partitions: []statestore.PartitionStatus{
			{PartitionID: 0, Role: statestore.RaftRoleLeader, LeaderID: "eu-1", Ready: true},
			{PartitionID: 2, Role: statestore.RaftRoleLeader, LeaderID: "eu-1", Ready: true},
		},
	}); err != nil {
		t.Fatalf("UpsertHeartbeat: %v", err)
	}

	resp, err := srv.GetConfig(context.Background(), &controlplanev1.GetConfigRequest{
		NodeId:        "gw-eu-1",
		KnownRevision: 3,
		Kind:          controlplanev1.AgentKind_AGENT_KIND_GATEWAY,
	})
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	if resp.GetRevision() != 3 || resp.GetConfig() == nil {
		t.Fatalf("response = %+v, want full live view", resp)
	}
	states := make(map[string]string)
	for _, node := range resp.GetConfig().GetNodes() {
		states[node.GetNodeId()] = node.GetState()
	}
	if states["eu-1"] != cpconfig.NodeStateReady {
		t.Errorf("eu-1 state = %q, want ready", states["eu-1"])
	}
	if states["eu-2"] != cpconfig.NodeStateDead {
		t.Errorf("eu-2 state = %q, want dead", states["eu-2"])
	}
	if states["us-1"] != cpconfig.NodeStateDead {
		t.Errorf("us-1 state = %q, want dead", states["us-1"])
	}
	var euPartition *controlplanev1.PartitionAssignment
	for _, assignment := range resp.GetConfig().GetPartitions() {
		if assignment.GetRegion() == "eu" && assignment.GetPartitionId() == 0 {
			euPartition = assignment
		}
	}
	if euPartition == nil || !euPartition.GetReady() || !euPartition.GetReadable() || !euPartition.GetWritable() {
		t.Fatalf("eu/0 = %+v, want ready/readable/writable", euPartition)
	}
}

func TestGetConfigGatewayWaitsForInitialReplicaHeartbeatsAtKnownRevision(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Unix(1000, 0).UTC()
	cfg := cpconfigtest.Config(3)
	store := statestore.NewMemory()
	srv := cpapi.New(store, cpapi.WithClock(fixedClock{now: now}))
	if err := store.ApplyConfig(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	for _, node := range cfg.Nodes[:len(cfg.Nodes)-1] {
		if _, err := store.UpsertHeartbeat(ctx, statestore.Heartbeat{
			NodeID: node.ID, Region: node.Region, ReceivedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	request := &controlplanev1.GetConfigRequest{
		NodeId: "gateway", Kind: controlplanev1.AgentKind_AGENT_KIND_GATEWAY,
		KnownRevision: cfg.Revision,
	}
	resp, err := srv.GetConfig(ctx, request)
	if err != nil || resp.GetRevision() != cfg.Revision || resp.GetConfig() != nil {
		t.Fatalf("partial observations: GetConfig = %v, %v, want revision only", resp, err)
	}
	request.KnownRevision--
	resp, err = srv.GetConfig(ctx, request)
	if err != nil || resp.GetRevision() != cfg.Revision || resp.GetConfig() == nil {
		t.Fatalf("new revision: GetConfig = %v, %v, want config", resp, err)
	}
	node := cfg.Nodes[len(cfg.Nodes)-1]
	if _, err := store.UpsertHeartbeat(ctx, statestore.Heartbeat{
		NodeID: node.ID, Region: node.Region, ReceivedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	request.KnownRevision = cfg.Revision
	resp, err = srv.GetConfig(ctx, request)
	if err != nil || resp.GetConfig() == nil {
		t.Fatalf("initial observations complete: GetConfig = %v, %v, want live view", resp, err)
	}
}

func TestGetConfigGatewayExpiresStaleNode(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0).UTC()
	clock := &mutableClock{now: now}
	store := statestore.NewMemory()
	srv := cpapi.New(store, cpapi.WithClock(clock), cpapi.WithNodeTTL(10*time.Second))
	if err := store.ApplyConfig(context.Background(), cpconfigtest.Config(3)); err != nil {
		t.Fatalf("ApplyConfig: %v", err)
	}
	if _, err := store.UpsertHeartbeat(context.Background(), statestore.Heartbeat{
		NodeID: "eu-1", Region: "eu", ReceivedAt: now,
		Partitions: []statestore.PartitionStatus{
			{PartitionID: 0, Role: statestore.RaftRoleLeader, LeaderID: "eu-1", Ready: true},
		},
	}); err != nil {
		t.Fatalf("UpsertHeartbeat: %v", err)
	}
	req := &controlplanev1.GetConfigRequest{
		NodeId: "gw-eu-1",
		Kind:   controlplanev1.AgentKind_AGENT_KIND_GATEWAY,
	}
	resp, err := srv.GetConfig(context.Background(), req)
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	state := ""
	for _, node := range resp.GetConfig().GetNodes() {
		if node.GetNodeId() == "eu-1" {
			state = node.GetState()
		}
	}
	if state != cpconfig.NodeStateReady {
		t.Fatalf("eu-1 state = %q, want ready", state)
	}

	req.KnownRevision = resp.GetRevision()
	clock.Advance(11 * time.Second)
	resp, err = srv.GetConfig(context.Background(), req)
	if err != nil {
		t.Fatalf("GetConfig after TTL: %v", err)
	}
	state = ""
	for _, node := range resp.GetConfig().GetNodes() {
		if node.GetNodeId() == "eu-1" {
			state = node.GetState()
		}
	}
	if state != cpconfig.NodeStateDead {
		t.Fatalf("eu-1 state = %q, want dead", state)
	}
}

func TestStoragePullUsesAppliedVotersAtSameRevision(t *testing.T) {
	ctx := t.Context()
	srv, store := testServer(t, time.Unix(1000, 0))
	cfg := cpconfigtest.ConfigWithCount(3, 1)
	cfg.Partitions[1].GroupID = "us-0"
	cfg.Nodes[3].State = cpconfig.NodeStateDraining
	// The leader has returned with a new address since the bootstrap snapshot.
	cfg.Nodes = append(cfg.Nodes, cpconfig.Node{ID: "us-4", Region: "us", Address: "old", State: cpconfig.NodeStateDead})
	if err := store.ApplyConfig(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	m := &cpconfig.GroupMembership{GroupID: "us-0", Region: "us", Index: 20, ReporterID: 4, Members: []cpconfig.GroupMember{
		{PeerID: 2, NodeID: "us-2", Address: "draining", RaftAddress: "r2", Voter: true},
		{PeerID: 3, NodeID: "us-3", Address: "follower", RaftAddress: "r3", Voter: true},
		{PeerID: 4, NodeID: "us-4", Address: "leader", RaftAddress: "r4", Voter: true},
		{PeerID: 5, NodeID: "us-5", Address: "learner", RaftAddress: "r5", Learner: true},
	}}
	_, err := store.UpsertHeartbeat(ctx, statestore.Heartbeat{NodeID: "us-4", Region: "us",
		Partitions: []statestore.PartitionStatus{{Role: statestore.RaftRoleLeader, Ready: true, Membership: m}}})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.GetConfig(ctx, &controlplanev1.GetConfigRequest{
		NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE, KnownRevision: cfg.Revision,
	})
	if err != nil || resp.Config != nil || !slices.Equal(resp.ReplicationTargets["us-0"].GetAddresses(), []string{"leader", "follower"}) {
		t.Fatalf("unexpected replication routes: %v, %v", resp, err)
	}
}

func TestGetConfigServesFullSnapshotAndRevisionOnly(t *testing.T) {
	t.Parallel()
	srv, store := testServer(t, time.Unix(1000, 0))
	cfg := cpconfigtest.Config(3)
	if err := store.ApplyConfig(context.Background(), cfg); err != nil {
		t.Fatalf("ApplyConfig: %v", err)
	}
	req := &controlplanev1.GetConfigRequest{
		NodeId:        "gw-eu-1",
		KnownRevision: 0,
		Kind:          controlplanev1.AgentKind_AGENT_KIND_GATEWAY,
	}
	resp, err := srv.GetConfig(context.Background(), req)
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	if resp.GetRevision() != 3 || resp.GetConfig() == nil {
		t.Fatalf("response = %+v", resp)
	}
	if resp.GetConfig().GetRevision() != 3 || resp.GetConfig().GetPartitionCount() != cpconfigtest.PartitionCount {
		t.Fatalf("config = %+v", resp.GetConfig())
	}
	if len(resp.GetConfig().GetPartitions()) != int(cpconfigtest.PartitionCount)*2 {
		t.Fatalf("assignments = %d", len(resp.GetConfig().GetPartitions()))
	}
	// У одной партиции независимые лидеры в eu и us.
	var euLeader, usLeader string
	for _, a := range resp.GetConfig().GetPartitions() {
		if a.GetPartitionId() != 0 {
			continue
		}
		switch a.GetRegion() {
		case "eu":
			euLeader = a.GetLeaderNodeId()
		case "us":
			usLeader = a.GetLeaderNodeId()
		}
	}
	if euLeader == "" || usLeader == "" || euLeader == usLeader {
		t.Fatalf("region-scoped leaders = eu %q, us %q", euLeader, usLeader)
	}

	// Revision совпадает у Storage Node: тело не передаётся, клиент сохраняет
	// last-known-good. Gateway в этом случае получает live-view.
	req.KnownRevision = 3
	req.Kind = controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE
	resp, err = srv.GetConfig(context.Background(), req)
	if err != nil {
		t.Fatalf("GetConfig(equal): %v", err)
	}
	if resp.GetRevision() != 3 || resp.GetConfig() != nil {
		t.Fatalf("equal revision response = %+v", resp)
	}

	// Более старая известная revision получает полный snapshot.
	req.KnownRevision = 2
	req.Kind = controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE
	resp, err = srv.GetConfig(context.Background(), req)
	if err != nil {
		t.Fatalf("GetConfig(older): %v", err)
	}
	if resp.GetConfig() == nil {
		t.Fatal("older revision got no config")
	}

	// Клиент впереди CP — это ошибка конфигурации, а не устаревшее тело.
	req.KnownRevision = 4
	if _, err := srv.GetConfig(context.Background(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("known-ahead code = %v, want FailedPrecondition", status.Code(err))
	}
}

type failingStore struct{ err error }

func (s failingStore) UpsertHeartbeat(context.Context, statestore.Heartbeat) (uint64, error) {
	return 0, s.err
}
func (s failingStore) Heartbeat(context.Context, string) (statestore.Heartbeat, bool, error) {
	return statestore.Heartbeat{}, false, s.err
}
func (s failingStore) HeartbeatReceipts(context.Context) ([]statestore.HeartbeatReceipt, error) {
	return nil, s.err
}
func (s failingStore) Config(context.Context) (statestore.Snapshot, error) {
	return statestore.Snapshot{}, s.err
}
func (s failingStore) LiveConfig(context.Context, time.Time, time.Duration) (statestore.Snapshot, error) {
	return statestore.Snapshot{}, s.err
}
func (s failingStore) ApplyConfig(context.Context, *cpconfig.Config) error { return s.err }

func TestStoreErrorsMapToUnavailable(t *testing.T) {
	t.Parallel()
	srv := cpapi.New(failingStore{err: errors.New("etcd down")}, cpapi.WithClock(fixedClock{now: time.Unix(1000, 0)}))
	if _, err := srv.ReportHeartbeat(context.Background(), validHeartbeat()); status.Code(err) != codes.Unavailable {
		t.Fatalf("heartbeat code = %v, want Unavailable", status.Code(err))
	}
	req := &controlplanev1.GetConfigRequest{NodeId: "gw-1", Kind: controlplanev1.AgentKind_AGENT_KIND_GATEWAY}
	if _, err := srv.GetConfig(context.Background(), req); status.Code(err) != codes.Unavailable {
		t.Fatalf("config code = %v, want Unavailable", status.Code(err))
	}
}

func serveBufconn(t *testing.T, ctx context.Context, srv *cpapi.Server) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	controlplanev1.RegisterControlPlaneAPIServer(grpcServer, srv)
	if err := srv.RegisterShards(ctx, grpcServer); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			t.Logf("grpc server stopped: %v", err)
		}
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})

	conn, err := grpc.DialContext(ctx, "bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestGRPCContractOverBufconn(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store := statestore.NewMemory()
	if err := store.ApplyConfig(ctx, cpconfigtest.Config(1)); err != nil {
		t.Fatalf("ApplyConfig: %v", err)
	}
	srv := cpapi.New(store, cpapi.WithClock(fixedClock{now: time.Unix(2000, 0)}))
	client := controlplanev1.NewControlPlaneAPIClient(serveBufconn(t, ctx, srv))
	if _, err := client.ReportHeartbeat(ctx, validHeartbeat()); err != nil {
		t.Fatalf("ReportHeartbeat: %v", err)
	}
	resp, err := client.GetConfig(ctx, &controlplanev1.GetConfigRequest{
		NodeId:        "gw-eu-1",
		KnownRevision: 0,
		Kind:          controlplanev1.AgentKind_AGENT_KIND_GATEWAY,
	})
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	if resp.GetRevision() != 1 || resp.GetConfig() == nil {
		t.Fatalf("response = %+v", resp)
	}
}

func TestAddShardRechecksCandidates(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := cpconfigtest.ConfigWithCount(1, 1)
	cfg.BucketCount = cpconfig.DefaultPartitionCount
	cfg.Partitions[0].GroupID, cfg.Partitions[1].GroupID = "eu0", "us0"
	store := statestore.NewMemory()
	if err := store.ApplyConfig(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	clock := &mutableClock{now: time.Unix(1000, 0)}
	srv := cpapi.New(store, cpapi.WithClock(clock), cpapi.WithNodeTTL(time.Minute))
	admin := spb.NewShardAdminClient(serveBufconn(t, ctx, srv))
	report := func(region, group string, term uint64) {
		t.Helper()
		node := "node-" + group
		_, err := srv.ReportHeartbeat(ctx, &controlplanev1.HeartbeatRequest{
			NodeId: node, Region: region,
			Partitions: []*controlplanev1.PartitionStatus{{
				PartitionId: 1, Role: controlplanev1.RaftRole_RAFT_ROLE_LEADER, Ready: true, Term: term, LeaderId: node,
				Membership: &controlplanev1.GroupMembership{
					GroupId: group, Region: region, PartitionId: 1, ReporterPeerId: 1, ConfigIndex: 1,
					Members: []*controlplanev1.GroupMember{{PeerId: 1, NodeId: node, Address: node + ":7000", RaftAddress: node + ":7001", Voter: true}},
				},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	list := func() *spb.GetCandidatesResponse {
		t.Helper()
		resp, err := admin.GetCandidates(ctx, &spb.GetCandidatesRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	report("eu", "eu1", 1)
	if got := list(); len(got.Candidates) != 0 || !strings.Contains(got.Unavailable["1"], "us") {
		t.Fatalf("missing region: %v", got)
	}
	report("us", "us1", 1)
	if got := list(); len(got.Candidates) != 1 || got.Candidates[0].ShardId != "1" || len(got.Unavailable) != 0 {
		t.Fatalf("unique candidates: %v", got)
	}
	// Terms from different groups are incomparable, even for the same shard.
	report("eu", "other", 9)
	req := &spb.AddShardRequest{ShardId: "1"}
	if _, err := admin.AddShard(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ambiguous add: %v", err)
	}
	if got := list(); len(got.Candidates) != 0 || !strings.Contains(got.Unavailable["1"], "eu=[eu1 other], us=[us1]") {
		t.Fatalf("ambiguous placement: %v", got)
	}
	// Choosing explicitly gets past discovery to the active shard check.
	// Neither eu0 nor us0 has reported a leader in this test.
	explicit := &spb.AddShardRequest{ShardId: "1", RaftGroupIdsByRegion: map[string]string{"eu": "eu1", "us": "us1"}}
	if _, err := admin.AddShard(ctx, explicit); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "no ready leader") {
		t.Fatalf("explicit selection: %v", err)
	}
	clock.Advance(time.Minute)
	if got := list(); got.NextShardId != "1" || len(got.Candidates) != 0 || len(got.Unavailable) != 0 {
		t.Fatalf("expired reports still listed: %v", got)
	}
	if _, err := admin.AddShard(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("expired reports: %v", err)
	}
	if snap, err := store.Config(ctx); err != nil || snap.Config.PartitionCount != 1 || snap.Revision != 1 {
		t.Fatalf("discovery changed the catalog: %v %v", snap, err)
	}
}

type admissionInspector struct {
	spb.UnimplementedBucketTransferServer
	id      string
	inspect chan chan struct{}
}

func (s admissionInspector) Inspect(ctx context.Context, _ *spb.GetConfigRequest) (*spb.Group, error) {
	if s.inspect != nil {
		release := make(chan struct{})
		select {
		case s.inspect <- release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &spb.Group{GroupId: "eu" + s.id, ShardId: s.id, Region: "eu", MasterRegion: "eu",
		Store: &spb.StoreConfig{MaxBytes: 1024, MaxVersions: 1, MaxValueBytes: 128}}, nil
}

func TestAddShardChangesDuringInspect(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	inspect := make(chan chan struct{})
	serve := func(id string, hold chan chan struct{}) string {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer()
		spb.RegisterBucketTransferServer(server, admissionInspector{id: id, inspect: hold})
		go server.Serve(listener)
		t.Cleanup(server.Stop)
		return listener.Addr().String()
	}
	a0, a1 := serve("0", nil), serve("1", inspect)
	store := statestore.NewMemory()
	if err := store.ApplyConfig(ctx, &cpconfig.Config{
		Revision: 1, PartitionCount: 1, BucketCount: cpconfig.DefaultPartitionCount,
		Regions:    []cpconfig.Region{{ID: "eu", Role: cpconfig.RegionRoleMaster}},
		Nodes:      []cpconfig.Node{{ID: "n0", Region: "eu", Address: a0}},
		Partitions: []cpconfig.PartitionAssignment{{Region: "eu", GroupID: "eu0", LeaderNodeID: "n0", ReplicaNodeIDs: []string{"n0"}}},
	}); err != nil {
		t.Fatal(err)
	}
	srv := cpapi.New(store)
	admin := spb.NewShardAdminClient(serveBufconn(t, ctx, srv))
	report := func(node string, shard uint32, membership *controlplanev1.GroupMembership) {
		t.Helper()
		_, err := srv.ReportHeartbeat(ctx, &controlplanev1.HeartbeatRequest{NodeId: node, Region: "eu", ConfigRevision: 1,
			Partitions: []*controlplanev1.PartitionStatus{{PartitionId: shard, LeaderId: node, Term: 1,
				Role: controlplanev1.RaftRole_RAFT_ROLE_LEADER, Ready: true, Membership: membership}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	member := func(group, node, addr string) *controlplanev1.GroupMembership {
		return &controlplanev1.GroupMembership{GroupId: group, Region: "eu", PartitionId: 1, ReporterPeerId: 1, ConfigIndex: 1,
			Members: []*controlplanev1.GroupMember{{PeerId: 1, NodeId: node, Address: addr, RaftAddress: "r1", Voter: true}}}
	}
	report("n0", 0, nil)
	m := member("eu1", "n1", a1)
	report("n1", 1, m)
	add := func(groups map[string]string, change func(), want codes.Code) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			_, err := admin.AddShard(ctx, &spb.AddShardRequest{ShardId: "1", RaftGroupIdsByRegion: groups})
			done <- err
		}()
		select {
		case release := <-inspect:
			change()
			close(release)
		case err := <-done:
			t.Fatalf("add returned before Inspect: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err := <-done; status.Code(err) != want {
			t.Fatalf("add returned %v, want %v", err, want)
		}
	}
	add(nil, func() {
		m.ConfigIndex++
		m.Members = append(m.Members, &controlplanev1.GroupMember{PeerId: 2, NodeId: "n2", Address: "n2:7000", RaftAddress: "r2", Learner: true})
		report("n1", 1, m)
	}, codes.Unavailable)
	add(nil, func() { report("n3", 1, member("other", "n3", "n3:7000")) }, codes.FailedPrecondition)
	add(map[string]string{"eu": "eu1"}, func() { report("n1", 1, m) }, codes.OK)
	snap, err := store.Config(ctx)
	if err != nil || snap.Revision != 2 || len(snap.AppliedMemberships) != 1 || snap.AppliedMemberships[0].Index != 2 ||
		len(snap.AppliedMemberships[0].Members) != 2 {
		t.Fatalf("wrong admitted membership: %v, %v", snap, err)
	}
}

func TestCPRPCDurationsIncludeRejectedCalls(t *testing.T) {
	t.Parallel()
	srv := cpapi.New(statestore.NewMemory())
	_, _ = srv.ReportHeartbeat(t.Context(), nil)
	_, _ = srv.GetConfig(t.Context(), nil)
	recorder := httptest.NewRecorder()
	srv.Metrics().Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(recorder.Body)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"report_heartbeat": true, "get_config": true}
	for _, metric := range families["oracache_cp_rpc_duration_seconds"].GetMetric() {
		for _, label := range metric.GetLabel() {
			if label.GetName() == "operation" && metric.GetHistogram().GetSampleCount() == 1 {
				delete(want, label.GetValue())
			}
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing CP histogram samples: %v", want)
	}
}
