//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/statestore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const integrationNodeTTL = 4 * time.Second

func TestEtcdControlPlane(t *testing.T) {
	volume := docker(t, "volume", "create")
	t.Cleanup(func() { docker(t, "volume", "rm", volume) })
	startEtcd := func(t *testing.T) string {
		t.Helper()
		return docker(t, "run", "--detach", "--publish", "127.0.0.1::2379",
			"--mount", "type=volume,source="+volume+",target=/integration-etcd",
			"quay.io/coreos/etcd:v3.6.16", "/usr/local/bin/etcd",
			"--listen-client-urls", "http://0.0.0.0:2379",
			"--advertise-client-urls", "http://127.0.0.1:2379", "--data-dir", "/integration-etcd")
	}
	container := startEtcd(t)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(docker(t, "logs", "--tail", "40", container))
		}
		docker(t, "rm", "--force", container)
	})
	options := storeOptions{
		backend:   "etcd",
		endpoints: "http://" + docker(t, "port", container, "2379/tcp"),
		prefix:    "/readiness",
		nodeTTL:   integrationNodeTTL,
	}
	waitForEtcd(t, options)

	t.Run("snapshot_survives_restart_and_concurrent_publishers", func(t *testing.T) {
		options.prefix = "/restart"
		testEtcdSnapshot(t, options)
	})
	t.Run("lease_expiry_and_receipt_retention", func(t *testing.T) {
		options.prefix = "/leases"
		testEtcdLeases(t, options)
	})
	t.Run("live_heartbeat_belongs_to_current_membership", func(t *testing.T) {
		options.prefix = "/membership"
		options.nodeTTL = 30 * time.Second
		testEtcdHeartbeatMembership(t, options)
	})
	bucketCatalog := func() *cpconfig.Config {
		cfg := cpconfigtest.ConfigWithCount(1, 1)
		cfg.BucketCount = partition.DefaultCount
		cfg.Partitions[0].GroupID, cfg.Partitions[1].GroupID = "eu-0", "us-0"
		return cfg
	}
	t.Run("bucket_storage_uses_applied_voters_at_known_revision", func(t *testing.T) {
		options.prefix = "/buckets"
		store, _, _ := openTestStore(t, options)
		cfg := bucketCatalog()
		publishConfig(t, store, cfg)
		client, _, _ := startTestCP(t, store)
		// The leader replaced us-2 with a voter outside the bootstrap catalog.
		m := &cpconfig.GroupMembership{GroupID: "us-0", Region: "us", Index: 20, ReporterID: 1, Members: []cpconfig.GroupMember{
			{PeerID: 1, NodeID: "us-1", Address: "10.0.1.1:7000", RaftAddress: "r1", Voter: true},
			{PeerID: 3, NodeID: "us-3", Address: "10.0.1.3:7000", RaftAddress: "r3", Voter: true},
		}}
		if _, err := store.UpsertHeartbeat(t.Context(), statestore.Heartbeat{
			NodeID: "us-1", Region: "us", ReceivedAt: time.Now(),
			Partitions: []statestore.PartitionStatus{{Role: statestore.RaftRoleLeader, Ready: true, Membership: m}},
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := client.GetConfig(t.Context(), &controlplanev1.GetConfigRequest{
			NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE, KnownRevision: cfg.Revision,
		})
		if err != nil || resp.Topology == nil || resp.Config != nil ||
			!slices.Equal(resp.ReplicationTargets["us-0"].GetAddresses(), []string{"10.0.1.1:7000", "10.0.1.3:7000"}) {
			t.Fatalf("replication targets after voter replacement: %v, %v", resp.GetReplicationTargets(), err)
		}
	})
	t.Run("bucket_catalog_published_after_startup", func(t *testing.T) {
		options.prefix = "/late-catalog"
		store, _, _ := openTestStore(t, options)
		early, _, _ := startTestCP(t, store)
		cfg := bucketCatalog()
		publishConfig(t, store, cfg)
		for _, req := range []*controlplanev1.GetConfigRequest{
			{NodeId: "gw-eu", Kind: controlplanev1.AgentKind_AGENT_KIND_GATEWAY},
			{NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE},
		} {
			if _, err := early.GetConfig(t.Context(), req); status.Code(err) != codes.Unavailable {
				t.Fatalf("%s received a catalog without a bucket map: %v", req.NodeId, err)
			}
		}
		restarted, _, _ := startTestCP(t, store)
		req := &controlplanev1.GetConfigRequest{NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE}
		resp, err := restarted.GetConfig(t.Context(), req)
		if err != nil || resp.GetConfig() == nil || resp.GetTopology().GetRevision() != 1 {
			t.Fatalf("missing catalog or initial map after restart: %v, %v", resp, err)
		}
	})
	t.Run("initial_shards_survive_restart", func(t *testing.T) {
		options.prefix = "/initial-shards"
		cfg := cpconfigtest.ConfigWithCount(1, 4)
		cfg.BucketCount, cfg.InitialShards = partition.DefaultCount, 2
		for i, p := range cfg.Partitions {
			cfg.Partitions[i].GroupID = fmt.Sprintf("%s-%d", p.Region, p.PartitionID)
		}
		store, _, _ := openTestStore(t, options)
		publishConfig(t, store, cfg)
		first, _, _ := startTestCP(t, store)
		req := &controlplanev1.GetConfigRequest{NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE}
		before, err := first.GetConfig(t.Context(), req)
		if err != nil || before.GetTopology().GetInitialShards() != 2 || len(before.GetTopology().GetCurrent()) != 2 {
			t.Fatalf("initial topology: %v %v", before, err)
		}
		for region, m := range before.Topology.Current {
			if len(m.Buckets) != 128 {
				t.Fatalf("%s: %d buckets", region, len(m.Buckets))
			}
			for i, b := range m.Buckets {
				if b.ShardId != fmt.Sprint(i%2) {
					t.Fatalf("%s bucket %d: %v", region, i, b)
				}
			}
		}
		cfg.Revision++
		cfg.InitialShards = 1
		if err := store.ApplyConfig(t.Context(), cfg); !errors.Is(err, cpconfig.ErrInvalidConfig) {
			t.Fatalf("changed bootstrap: %v", err)
		}
		next, _, _ := openTestStore(t, options)
		second, _, _ := startTestCP(t, next)
		after, err := second.GetConfig(t.Context(), req)
		if err != nil || !proto.Equal(before.Topology, after.GetTopology()) {
			t.Fatalf("topology changed on restart: %v %v", after, err)
		}
	})
	t.Run("bucket_ninth_shard_restart", func(t *testing.T) {
		opts := options
		opts.prefix = "/ninth"
		opts.nodeTTL = 30 * time.Second
		testNinthShard(t, opts)
	})
	t.Run("bucket_learner_elected_after_admission", func(t *testing.T) {
		opts := options
		opts.prefix = "/new-leader"
		testAdmittedLearner(t, opts)
	})
	t.Run("bucket_coordinator_takeover", func(t *testing.T) {
		options.prefix = "/takeover"
		store, _, _ := openTestStore(t, options)
		cfg := bucketCatalog()
		publishConfig(t, store, cfg)
		first, _, _ := startTestCP(t, store)
		state := store.(*statestore.EtcdStore)
		old, revision, err := state.LoadShards(t.Context())
		if err != nil || revision == 0 {
			t.Fatalf("bucket snapshot not created: %d, %v", revision, err)
		}
		next, _, _ := openTestStore(t, options)
		second, _, _ := startTestCP(t, next)
		got, rev, err := state.SaveShards(t.Context(), revision, old)
		if err != nil || rev <= revision || bytes.Equal(got, old) {
			t.Fatalf("stale CAS did not return the new coordinator's snapshot: %d, %v", rev, err)
		}
		req := &controlplanev1.GetConfigRequest{NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE, KnownRevision: cfg.Revision}
		if _, err := first.GetConfig(t.Context(), req); status.Code(err) != codes.Unavailable {
			t.Fatalf("previous coordinator served a stale map: %v", err)
		}
		if resp, err := second.GetConfig(t.Context(), req); err != nil || resp.GetTopology().GetRevision() != 1 || resp.Revision != cfg.Revision {
			t.Fatalf("unexpected map after takeover: %v, %v", resp, err)
		}
		cfg.Revision++
		cfg.Partitions[0].GroupID = "another-group"
		if err := next.ApplyConfig(t.Context(), cfg); !errors.Is(err, cpconfig.ErrInvalidConfig) {
			t.Fatalf("rebound a live bucket to a different group: %v", err)
		}
	})
	t.Run("bucket_failed_metrics_bind_keeps_coordinator", func(t *testing.T) {
		options.prefix = "/metrics-bind"
		store, _, _ := openTestStore(t, options)
		publishConfig(t, store, bucketCatalog())
		first, _, _ := startTestCP(t, store)
		reserved, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer reserved.Close()
		if err := run(t.Context(), "127.0.0.1:0", reserved.Addr().String(), options, slog.Default()); err == nil || !strings.Contains(err.Error(), "metrics listen") {
			t.Fatalf("expected metrics bind failure: %v", err)
		}
		req := &controlplanev1.GetConfigRequest{NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE}
		if resp, err := first.GetConfig(t.Context(), req); err != nil || resp.GetTopology().GetRevision() != 1 {
			t.Fatalf("failed startup displaced the active CP: %v, %v", resp, err)
		}
	})
	t.Run("bucket_bootstrap_is_one_time_only", func(t *testing.T) {
		options.prefix = "/bootstrap-once"
		store, _, closeStore := openTestStore(t, options)
		cfg := bucketCatalog()
		if err := store.(*statestore.EtcdStore).BootstrapConfig(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
		// First process died after catalog creation but before the first map.
		closeStore()
		next, _, _ := openTestStore(t, options)
		_, api, stop := startTestCP(t, next)
		stop()
		api.Close()
		key := options.prefix + "/sharding/state"
		if n := docker(t, "exec", container, "/usr/local/bin/etcdctl", "del", key); n != "1" {
			t.Fatalf("expected one test snapshot, deleted %s", n)
		}
		// Neither bootstrap nor a regular catalog update may recreate the marker.
		state := next.(*statestore.EtcdStore)
		if err := state.BootstrapConfig(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
		cfg.Revision++
		publishConfig(t, next, cfg)
		if _, restarted, err := newServer(t.Context(), next, slog.Default()); err == nil {
			restarted.Close()
			t.Fatal("CP started without the persisted map")
		} else if !strings.Contains(err.Error(), "missing sharding state") {
			t.Fatal(err)
		}
		if _, rev, err := state.LoadShards(t.Context()); err != nil || rev != 0 {
			t.Fatalf("lost map was recreated: revision %d, error %v", rev, err)
		}
	})
	t.Run("live_view_uses_highest_observed_raft_term", func(t *testing.T) {
		options.prefix = "/raft-term"
		options.nodeTTL = 30 * time.Second
		store, _, _ := openTestStore(t, options)
		publishConfig(t, store, cpconfigtest.Config(1))
		report := func(node string, term uint64, role statestore.RaftRole) {
			t.Helper()
			if _, err := store.UpsertHeartbeat(t.Context(), statestore.Heartbeat{
				NodeID: node, Region: "eu", ReceivedAt: time.Now(),
				Partitions: []statestore.PartitionStatus{{PartitionID: 0, Term: term, Role: role, Ready: true}},
			}); err != nil {
				t.Fatal(err)
			}
		}
		report("eu-1", 1, statestore.RaftRoleLeader)
		report("eu-2", 2, statestore.RaftRoleFollower)

		view, err := store.LiveConfig(t.Context(), time.Now(), options.nodeTTL)
		if err != nil {
			t.Fatal(err)
		}
		assignment, ok := view.Config.Assignment("eu", 0)
		if !ok || view.Revision != 1 || assignment.ObservedTerm != 2 ||
			assignment.Readable || assignment.Writable ||
			!reflect.DeepEqual(assignment.ReadyReplicaNodeIDs, []string{"eu-2"}) {
			t.Fatalf("revision %d: expected only the term-2 follower to be eligible: %+v", view.Revision, assignment)
		}
	})
	for _, mode := range []string{"cp_restart", "etcd_container_recreated"} {
		t.Run(mode, func(t *testing.T) {
			testEtcdRecovery(t, options, func(prefix string) string {
				// Remove only soft state; natural lease expiry is tested above.
				docker(t, "exec", container, "etcdctl", "del", prefix+"/heartbeats/", "--prefix")
				if mode == "etcd_container_recreated" {
					docker(t, "stop", "--time", "10", container)
					docker(t, "rm", container)
					container = startEtcd(t)
				}
				options.endpoints = "http://" + docker(t, "port", container, "2379/tcp")
				return options.endpoints
			})
		})
	}
	t.Run("backend_outage_keeps_gateway_map", func(t *testing.T) {
		options.prefix = "/outage"
		store, _, _ := openTestStore(t, options)
		publishConfig(t, store, cpconfigtest.Config(1))
		client, api, _ := startTestCP(t, store)
		reportLeader(t, client)
		poller, router := attachTestGateway(t, client)
		before := router.Routes()
		if before.Revision != 1 || before.ReadRoutes[0].NodeID != "eu-1" {
			t.Fatalf("initial routes = %+v", before)
		}

		docker(t, "stop", "--time", "0", container)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := client.ReportHeartbeat(ctx, &controlplanev1.HeartbeatRequest{NodeId: "eu-1", Region: "eu"})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("heartbeat during etcd outage = %v, want Unavailable", err)
		}
		if err := poller.Refresh(t.Context()); status.Code(err) != codes.Unavailable {
			t.Fatalf("refresh during etcd outage = %v, want Unavailable", err)
		}
		if after := router.Routes(); !reflect.DeepEqual(after, before) {
			t.Fatalf("routes changed during etcd outage: before %+v, after %+v", before, after)
		}
		var metrics bytes.Buffer
		if err := api.Metrics().Render(&metrics); err != nil {
			t.Fatalf("cannot collect CP metrics during etcd outage: %v", err)
		}
		if !strings.Contains(metrics.String(), cpmetrics.ConfigPullTotal+`{result="error"} 1`) {
			t.Fatalf("outage not visible in CP metrics:\n%s", metrics.String())
		}
		t.Logf("gRPC Unavailable preserved route %s at revision %d", before.ReadRoutes[0].NodeID, before.Revision)
	})
}

func testEtcdSnapshot(t *testing.T, options storeOptions) {
	options.devCluster = true
	first, revision, closeStore := openTestStore(t, options)
	base := cpconfig.SyntheticDevCluster()
	if revision != base.Revision {
		t.Fatalf("bootstrap revision = %d, want %d", revision, base.Revision)
	}
	client, _, stopCP := startTestCP(t, first)
	assertConfig(t, client, base)

	second, _, _ := openTestStore(t, options)
	const highest = 12
	start := make(chan struct{})
	results := make(chan error, highest-1)
	for i := uint64(2); i <= highest; i++ {
		config := base.Clone()
		config.Revision = i
		config.Nodes[0].Address = fmt.Sprintf("publisher-%d:7000", i)
		store := first
		if i%2 == 0 {
			store = second
		}
		go func() {
			<-start
			results <- store.ApplyConfig(t.Context(), config)
		}()
	}
	close(start)
	var last uint64
	for range highest - 1 {
		if err := <-results; err != nil && !errors.Is(err, cpconfig.ErrStaleRevision) {
			t.Fatalf("concurrent publish: %v", err)
		}
		snapshot, err := second.Config(t.Context())
		if err != nil || snapshot.Config == nil || snapshot.Revision < last ||
			snapshot.Revision != snapshot.Config.Revision ||
			snapshot.Config.Nodes[0].Address != fmt.Sprintf("publisher-%d:7000", snapshot.Revision) {
			t.Fatalf("publish readback: last=%d, snapshot=%+v, err=%v", last, snapshot, err)
		}
		last = snapshot.Revision
	}
	want := base.Clone()
	want.Revision = highest
	want.Nodes[0].Address = fmt.Sprintf("publisher-%d:7000", highest)
	assertConfig(t, client, want)
	if err := second.ApplyConfig(t.Context(), want); !errors.Is(err, cpconfig.ErrStaleRevision) {
		t.Fatalf("duplicate revision = %v, want ErrStaleRevision", err)
	}
	wrongCount := cpconfigtest.Config(highest + 1)
	if err := second.ApplyConfig(t.Context(), wrongCount); !errors.Is(err, cpconfig.ErrPartitionCountChanged) {
		t.Fatalf("changed partition count = %v, want ErrPartitionCountChanged", err)
	}
	bad := want.Clone()
	bad.Revision++
	bad.Nodes[0].Address = ""
	if err := second.ApplyConfig(t.Context(), bad); !errors.Is(err, cpconfig.ErrInvalidConfig) {
		t.Fatalf("invalid config = %v, want ErrInvalidConfig", err)
	}

	stopCP()
	closeStore()
	options.devCluster = false
	options.configPath = filepath.Join(t.TempDir(), "newer-bootstrap.json")
	newerBootstrap := base.Clone()
	newerBootstrap.Revision = highest + 100
	if err := second.(*statestore.EtcdStore).BootstrapConfig(t.Context(), newerBootstrap); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(newerBootstrap)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(options.configPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	restarted, revision, _ := openTestStore(t, options)
	client, _, _ = startTestCP(t, restarted)
	assertConfig(t, client, want)
	if revision != highest {
		t.Fatalf("startup revision after restart = %d, want %d", revision, highest)
	}
	t.Logf("persisted revision %d and its snapshot survived CP restart with bootstrap revision %d", revision, newerBootstrap.Revision)
}

func testEtcdLeases(t *testing.T, options storeOptions) {
	store, _, closeStore := openTestStore(t, options)
	config := cpconfigtest.Config(1)
	publishConfig(t, store, config)
	client, _, stopCP := startTestCP(t, store)
	reportLeader(t, client)

	// This view would be expired if CP wall-clock time were used for liveness.
	view, err := store.LiveConfig(t.Context(), time.Now().Add(time.Hour), integrationNodeTTL)
	if err != nil || view.Config == nil || !view.Config.Partitions[0].Writable {
		t.Fatalf("live lease with skewed CP clock: view = %+v, error = %v", view, err)
	}

	stopCP()
	closeStore()
	store, _, _ = openTestStore(t, options)
	client, api, _ := startTestCP(t, store)
	poller, router := attachTestGateway(t, client)
	if routes := router.Routes(); routes.Revision != 1 || routes.ReadRoutes[0].NodeID != "eu-1" {
		t.Fatalf("routes after restart with active lease = %+v", routes)
	}

	eventually(t, 12*time.Second, func() bool {
		_, ok, err := store.Heartbeat(t.Context(), "eu-1")
		return err == nil && !ok
	})
	if err := poller.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	routes := router.Routes()
	if routes.Revision != 1 || len(routes.ReadRoutes) != 0 || len(routes.WriteRoutes) != 0 {
		t.Fatalf("routes after lease expiry = %+v, want unroutable at revision 1", routes)
	}
	age, ok := heartbeatAge(t, api)
	if !ok || age < integrationNodeTTL.Seconds() {
		t.Fatalf("heartbeat age after lease expiry = %f, present = %t", age, ok)
	}
	t.Logf("lease expired at revision %d, heartbeat age still exposed at %.2fs", routes.Revision, age)

}

func testEtcdHeartbeatMembership(t *testing.T, options storeOptions) {
	store, _, _ := openTestStore(t, options)
	config := cpconfigtest.Config(1)
	publishConfig(t, store, config)
	client, api, _ := startTestCP(t, store)
	reportLeader(t, client)
	assertWriteReady := func(want bool) {
		t.Helper()
		view, err := store.LiveConfig(t.Context(), time.Now(), options.nodeTTL)
		if err != nil {
			t.Fatal(err)
		}
		if got := view.Config.Partitions[0].Writable; got != want {
			t.Fatalf("revision %d write readiness = %t, want %t", view.Revision, got, want)
		}
	}
	assertWriteReady(true)

	removed := config.Clone()
	removed.Revision = 2
	removed.Nodes = removed.Nodes[1:]
	for i := range removed.Partitions {
		partition := &removed.Partitions[i]
		if partition.Region == "eu" {
			partition.ReplicaNodeIDs = []string{"eu-2"}
			partition.LeaderNodeID = "eu-2"
		}
	}
	publishConfig(t, store, removed)
	reportLeader(t, client) // Reports from the removed pair must not leave receipts.
	if _, ok := heartbeatAge(t, api); ok {
		t.Fatal("removed node still has a heartbeat age metric")
	}
	config.Revision = 3
	publishConfig(t, store, config)
	if _, present, err := store.Heartbeat(t.Context(), "eu-1"); err != nil || !present {
		t.Fatalf("old lease must still exist to exercise rapid re-add: present=%t, err=%v", present, err)
	}
	if _, ok := heartbeatAge(t, api); ok {
		t.Fatal("re-added node regained a receipt from before it was configured")
	}
	assertWriteReady(false)
	reportLeader(t, client)
	if _, ok := heartbeatAge(t, api); !ok {
		t.Fatal("fresh heartbeat after re-add did not restore the age metric")
	}
	assertWriteReady(true)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	response, err := client.ReportHeartbeat(ctx, &controlplanev1.HeartbeatRequest{NodeId: "eu-1", Region: "us"})
	if err != nil || !response.GetAccepted() {
		t.Fatalf("heartbeat not acknowledged: %v, %v", response, err)
	}
	assertWriteReady(true)
}

// Storage agents are simulated; CP, Gateway polling and etcd are real.
func testEtcdRecovery(t *testing.T, options storeOptions, recoverEtcd func(string) string) {
	options.prefix, options.nodeTTL = "/"+t.Name(), time.Minute
	store, _, closeStore := openTestStore(t, options)
	config := cpconfigtest.ConfigWithCount(7, 1)
	publishConfig(t, store, config)
	client, api, stopCP := startTestCP(t, store)
	membership := func(region string) *controlplanev1.GroupMembership {
		m := &controlplanev1.GroupMembership{GroupId: region + "/0/1", Region: region, ReporterPeerId: 1, ConfigIndex: 10, Term: 2}
		for i, suffix := range []string{"-1", "-2"} {
			node, _ := config.NodeByID(region + suffix)
			m.Members = append(m.Members, &controlplanev1.GroupMember{
				PeerId: uint64(i + 1), NodeId: node.ID, Address: node.Address,
				RaftAddress: "http://" + node.Address + "/raft", Voter: true,
			})
		}
		return m
	}
	master, replica := membership("eu"), membership("us")
	report := func(m *controlplanev1.GroupMembership, index uint64, reads ...*controlplanev1.ReplicaReadStatus) {
		t.Helper()
		peer := slices.IndexFunc(m.Members, func(p *controlplanev1.GroupMember) bool { return p.PeerId == m.ReporterPeerId })
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		response, err := client.ReportHeartbeat(ctx, &controlplanev1.HeartbeatRequest{
			NodeId: m.Members[peer].NodeId, Region: m.Region,
			Partitions: []*controlplanev1.PartitionStatus{{
				Role: controlplanev1.RaftRole_RAFT_ROLE_LEADER, Term: m.Term, Ready: true,
				CommitIndex: index, AppliedIndex: index, Membership: m, ReplicaReads: reads,
			}},
		})
		if err != nil || !response.GetAccepted() || response.GetConfigRevision() != 7 {
			t.Fatalf("leader heartbeat: response %v, error %v", response, err)
		}
	}
	report(replica, 10)
	report(master, 10)
	// Add a learner, replace eu-2 with it, then elect eu-3 as leader.
	master.ConfigIndex++
	master.Members = append(master.Members, &controlplanev1.GroupMember{
		PeerId: 3, NodeId: "eu-3", Address: "10.0.0.3:7000",
		RaftAddress: "http://10.0.0.3:7001/raft", Learner: true,
	})
	report(master, 11)
	assertEtcdDiscovery(t, api, map[string]string{
		"eu-1": "10.0.0.1:7000", "eu-2": "10.0.0.2:7000", "eu-3": "10.0.0.3:7001",
	})
	master.ConfigIndex++
	master.Members[2].Learner, master.Members[2].Voter = false, true
	master.Members = []*controlplanev1.GroupMember{master.Members[0], master.Members[2]}
	master.RemovedIds, master.ReporterPeerId, master.Term = []uint64{2}, 3, 3
	report(master, 13)

	for i, state := range []struct {
		name     string
		observed bool
		paused   bool
	}{
		{name: "unknown"},
		{name: "paused", observed: true, paused: true},
		{name: "allowed", observed: true},
	} {
		t.Logf("recover read decision: %s", state.name)
		index := uint64(14 + 2*i)
		if state.observed {
			report(master, index, &controlplanev1.ReplicaReadStatus{Region: "us", Paused: state.paused})
		}
		stopCP()
		closeStore()
		options.endpoints = recoverEtcd(options.prefix)
		options.configPath = filepath.Join(t.TempDir(), "missing-bootstrap.json")
		waitForEtcd(t, options)
		store, _, closeStore = openTestStore(t, options)
		client, api, stopCP = startTestCP(t, store)
		router, err := gateway.NewRouter("us")
		if err != nil {
			t.Fatal(err)
		}
		poller := gateway.NewPoller(client, router, "gw-us")
		check := func(live, paused bool) {
			t.Helper()
			view, err := store.LiveConfig(t.Context(), time.Now(), options.nodeTTL)
			if err != nil {
				t.Fatal(err)
			}
			if view.Revision != 7 || len(view.Config.Memberships) != 2 {
				t.Fatalf("recovered snapshot: %+v", view)
			}
			for _, want := range []*controlplanev1.GroupMembership{master, replica} {
				want = proto.Clone(want).(*controlplanev1.GroupMembership)
				want.Confirmed = live
				memberships := view.Config.ToProto().Memberships
				j := slices.IndexFunc(memberships, func(m *controlplanev1.GroupMembership) bool { return m.Region == want.Region })
				if j < 0 || !proto.Equal(memberships[j], want) {
					t.Fatalf("recovered memberships = %v, want %v", memberships, want)
				}
			}
			a, _ := view.Config.Assignment("us", 0)
			if a.Ready != live || a.ReplicationReadObserved != state.observed ||
				a.ReplicationReadPaused != paused || a.Readable != (live && state.observed && !paused) {
				t.Fatalf("recovered read decision: %+v", a)
			}
			if err := poller.Refresh(t.Context()); err != nil {
				t.Fatal(err)
			}
			routes := router.Routes()
			readRegion, writeNode := "", ""
			if live {
				writeNode = "eu-3"
				if state.observed {
					readRegion = "us"
					if paused {
						readRegion = "eu"
					}
				}
			}
			if routes.Revision != 7 || routes.ReadRoutes[0].Region != readRegion || routes.WriteRoutes[0].NodeID != writeNode {
				t.Fatalf("routes = %+v, want read region %q and write node %q", routes, readRegion, writeNode)
			}
			candidates, err := router.AdminCandidates(master.GroupId, "eu", 0)
			slices.Sort(candidates)
			if err != nil || !slices.Equal(candidates, []string{"10.0.0.1:7000", "10.0.0.3:7000"}) {
				t.Fatalf("admin candidates = %v, error = %v", candidates, err)
			}
			assertEtcdDiscovery(t, api, map[string]string{"eu-1": "10.0.0.1:7000", "eu-3": "10.0.0.3:7001"})
		}
		check(false, state.paused)
		// Fresh reports restore liveness but must preserve read decisions.
		report(replica, index+1)
		report(master, index+1)
		check(true, state.paused)
		if state.name == "allowed" {
			report(master, index-1, &controlplanev1.ReplicaReadStatus{Region: "us", Paused: true})
			check(true, false) // An older applied index cannot revoke permission.
			report(master, index+2, &controlplanev1.ReplicaReadStatus{Region: "us", Paused: true})
			check(true, true)
		}
	}
}

func assertEtcdDiscovery(t *testing.T, api *cpapi.Server, want map[string]string) {
	t.Helper()
	recorder := httptest.NewRecorder()
	api.StorageDiscovery(recorder, httptest.NewRequest(http.MethodGet, "/sd/storage?region=eu", nil))
	var groups []struct {
		Targets []string          `json:"targets"`
		Labels  map[string]string `json:"labels"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &groups); err != nil || recorder.Code != http.StatusOK {
		t.Fatalf("storage discovery: status %d, body %s, error %v", recorder.Code, recorder.Body, err)
	}
	got := make(map[string]string)
	for _, group := range groups {
		id := group.Labels["node_id"]
		if len(group.Targets) != 1 || group.Labels["region"] != "eu" || got[id] != "" {
			t.Fatalf("invalid discovery group: %+v", group)
		}
		got[id] = group.Targets[0]
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("discovery = %v, want %v", got, want)
	}
}

func waitForEtcd(t *testing.T, options storeOptions) {
	t.Helper()
	eventually(t, 15*time.Second, func() bool {
		_, _, closeStore, err := openStore(t.Context(), options)
		if err != nil {
			return false
		}
		closeStore()
		return true
	})
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	// On the first run Docker prints image pull progress to stderr. Keep it
	// out of container IDs, volume names and published port addresses.
	cmd := exec.CommandContext(ctx, "docker", args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("docker %s: %v\n%s%s", args[0], err, output, stderr.Bytes())
	}
	if args[0] == "logs" {
		output = append(output, stderr.Bytes()...)
	}
	return strings.TrimSpace(string(output))
}

func eventually(t *testing.T, wait time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("condition did not hold within %v", wait)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func openTestStore(t *testing.T, options storeOptions) (statestore.Store, uint64, func()) {
	t.Helper()
	store, revision, closeStore, err := openStore(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	closeStore = sync.OnceFunc(closeStore)
	t.Cleanup(closeStore)
	return store, revision, closeStore
}

func startTestCP(t *testing.T, store statestore.Store) (controlplanev1.ControlPlaneAPIClient, *cpapi.Server, func()) {
	t.Helper()
	conn, api, stop := startTestCPConn(t, store, "127.0.0.1:0")
	return controlplanev1.NewControlPlaneAPIClient(conn), api, stop
}

func startTestCPConn(t *testing.T, store statestore.Store, addr string) (*grpc.ClientConn, *cpapi.Server, func()) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server, api, err := newServer(t.Context(), store, logger, cpapi.WithNodeTTL(integrationNodeTTL))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(api.Close)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	stop := sync.OnceFunc(func() {
		server.Stop()
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("CP server: %v", err)
		}
	})
	t.Cleanup(stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, api, stop
}

// The first post-admission heartbeat may come from a newly promoted voter.
// Reopen etcd before it arrives to rule out reliance on CP discovery state.
func testAdmittedLearner(t *testing.T, opts storeOptions) {
	ctx := t.Context()
	store, _, closeStore := openTestStore(t, opts)
	cfg := &cpconfig.Config{
		Revision: 1, PartitionCount: 1, BucketCount: partition.DefaultCount,
		Regions:    []cpconfig.Region{{ID: "eu", Role: cpconfig.RegionRoleMaster}},
		Nodes:      []cpconfig.Node{{ID: "n0", Region: "eu", Address: "n0:7000"}},
		Partitions: []cpconfig.PartitionAssignment{{Region: "eu", GroupID: "eu0", LeaderNodeID: "n0", ReplicaNodeIDs: []string{"n0"}}},
	}
	publishConfig(t, store, cfg)
	state := store.(*statestore.EtcdStore)
	_, prev, err := state.LoadShards(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Revision, cfg.PartitionCount = 2, 2
	cfg.Nodes = append(cfg.Nodes, cpconfig.Node{ID: "n1", Region: "eu", Address: "n1:7000"})
	cfg.Partitions = append(cfg.Partitions, cpconfig.PartitionAssignment{
		AddedRevision: 2, PartitionID: 1, Region: "eu", GroupID: "eu1", LeaderNodeID: "n1", ReplicaNodeIDs: []string{"n1"},
	})
	m := cpconfig.GroupMembership{Region: "eu", GroupID: "eu1", PartitionID: 1, Term: 2, Index: 3, ReporterID: 1,
		Members: []cpconfig.GroupMember{
			{PeerID: 1, NodeID: "n1", Address: "n1:7000", RaftAddress: "r1", Voter: true},
			{PeerID: 2, NodeID: "n2", Address: "n2:7000", RaftAddress: "r2", Learner: true},
		}}
	cfg.Memberships = []cpconfig.GroupMembership{m}
	if _, rev, err := state.AppendShard(ctx, prev, []byte("plan"), cfg); err != nil || rev == prev {
		t.Fatalf("admission: revision %d, %v", rev, err)
	}
	closeStore()
	reopened, _, _ := openTestStore(t, opts)
	m.Members[1].Learner, m.Members[1].Voter = false, true
	m.Term, m.Index, m.ReporterID = 3, 4, 2
	for _, revision := range []uint64{1, 2} {
		_, err := reopened.UpsertHeartbeat(ctx, statestore.Heartbeat{
			NodeID: "n2", Region: "eu", ConfigRevision: revision, ReceivedAt: time.Now(),
			Partitions: []statestore.PartitionStatus{{PartitionID: 1, Role: statestore.RaftRoleLeader, Ready: true, Term: m.Term, Membership: &m}},
		})
		if err != nil {
			t.Fatal(err)
		}
		view, err := reopened.LiveConfig(ctx, time.Now(), opts.nodeTTL)
		if err != nil {
			t.Fatal(err)
		}
		a, ok := view.Config.Assignment("eu", 1)
		if !ok || a.ObservedTerm != m.Term || a.Ready != (revision == 2) || a.Ready && a.LeaderNodeID != "n2" {
			t.Fatalf("promoted leader at catalog revision %d: %+v", revision, a)
		}
	}
}

// Start with a single catalog entry. All subsequent groups are new to CP.
// No node restarts or manual heartbeat injection during the takeover.
func testNinthShard(t *testing.T, opts storeOptions) {
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	store, _, _ := openTestStore(t, opts)
	listen := func() net.Listener {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lis.Close() })
		return lis
	}
	var conn *grpc.ClientConn
	var api *cpapi.Server
	var stop func()
	for i := range uint32(9) {
		rpc, raft := listen(), listen()
		id := strconv.Itoa(int(i))
		group, member := "eu-"+id, "node-"+id
		peer := node.Peer{ID: 1, NodeID: member, ClientAddr: rpc.Addr().String(), RaftURL: "http://" + raft.Addr().String() + "/raft"}
		if i == 0 {
			publishConfig(t, store, &cpconfig.Config{
				Revision: 1, PartitionCount: 1, BucketCount: partition.DefaultCount,
				Regions:    []cpconfig.Region{{ID: "eu", Role: cpconfig.RegionRoleMaster}},
				Nodes:      []cpconfig.Node{{ID: member, Region: "eu", Address: peer.ClientAddr, RaftAddress: peer.RaftURL}},
				Partitions: []cpconfig.PartitionAssignment{{Region: "eu", GroupID: group, LeaderNodeID: member, ReplicaNodeIDs: []string{member}}},
			})
			conn, api, stop = startTestCPConn(t, store, "127.0.0.1:0")
		}
		n, err := node.New(node.Config{
			NodeID: member, Region: "eu", ShardID: i, GroupID: group, PeerID: 1, Peers: []node.Peer{peer},
			BucketRouting: true, GRPCListener: rpc, RaftListener: raft, CPAddr: conn.Target(),
			TickInterval: 10 * time.Millisecond, ElectionTicks: 10, HeartbeatInterval: 300 * time.Millisecond,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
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
		if i == 0 {
			continue
		}
		admin := spb.NewShardAdminClient(conn)
		req := &spb.AddShardRequest{ShardId: id, RaftGroupIdsByRegion: map[string]string{"eu": group}}
		if i == 8 {
			req.RaftGroupIdsByRegion = nil // Add without listing candidates first.
		}
		var op *spb.Operation
		eventually(t, 12*time.Second, func() bool {
			op, err = admin.AddShard(ctx, req)
			if err != nil && status.Code(err) != codes.Unavailable {
				t.Fatal(err)
			}
			return err == nil
		})
		if i == 8 {
			stop()
			api.Close()
			next, _, _ := openTestStore(t, opts)
			conn, _, _ = startTestCPConn(t, next, conn.Target())
			admin = spb.NewShardAdminClient(conn)
			if _, err := admin.AddShard(ctx, req); status.Code(err) != codes.AlreadyExists {
				t.Fatalf("admitted the same groups twice: %v", err)
			}
		}
		eventually(t, 20*time.Second, func() bool {
			result, err := admin.GetOperation(ctx, &spb.GetOperationRequest{OperationId: op.Id})
			if err != nil || result.Status == "BLOCKED" {
				t.Fatalf("operation %s after admission: %v, %v", op.Id, result, err)
			}
			return result.Status == "DONE"
		})
	}
	view, err := controlplanev1.NewControlPlaneAPIClient(conn).GetConfig(ctx, &controlplanev1.GetConfigRequest{
		Kind: controlplanev1.AgentKind_AGENT_KIND_GATEWAY, NodeId: "gw",
	})
	if err != nil || view.Revision != 9 || view.GetConfig().GetPartitionCount() != 9 {
		t.Fatalf("ninth shard missing: %v, %v", view, err)
	}
	counts := make(map[string]int)
	for id, r := range view.Topology.Current["eu"].Buckets {
		if r.ShardId != view.Topology.Target[id] || r.GroupId != "eu-"+r.ShardId {
			t.Fatalf("bucket %d has inconsistent placement: %v", id, r)
		}
		counts[r.ShardId]++
	}
	if len(counts) != 9 || counts["8"] != 14 {
		t.Fatalf("unexpected placement: %v", counts)
	}
}

func publishConfig(t *testing.T, store statestore.Store, config *cpconfig.Config) {
	t.Helper()
	if err := store.ApplyConfig(t.Context(), config); err != nil {
		t.Fatal(err)
	}
}

func assertConfig(t *testing.T, client controlplanev1.ControlPlaneAPIClient, want *cpconfig.Config) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	response, err := client.GetConfig(ctx, &controlplanev1.GetConfigRequest{
		NodeId: "eu-1", Kind: controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE,
	})
	// No node has reported in this scenario. GetConfig now returns a live view
	// to storage agents as well as gateways, while preserving the topology.
	want = want.Clone()
	for i := range want.Nodes {
		want.Nodes[i].State = cpconfig.NodeStateDead
	}
	for i := range want.Partitions {
		want.Partitions[i].Ready = false
		want.Partitions[i].Readable = false
		want.Partitions[i].Writable = false
	}
	if err != nil || response.GetRevision() != want.Revision || !proto.Equal(response.GetConfig(), want.ToProto()) {
		t.Fatalf("GetConfig revision = %d, error = %v, want snapshot at revision %d", response.GetRevision(), err, want.Revision)
	}
}

func reportLeader(t *testing.T, client controlplanev1.ControlPlaneAPIClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	response, err := client.ReportHeartbeat(ctx, &controlplanev1.HeartbeatRequest{
		NodeId: "eu-1", Region: "eu",
		Partitions: []*controlplanev1.PartitionStatus{{
			PartitionId: 0, Ready: true, Role: controlplanev1.RaftRole_RAFT_ROLE_LEADER, Term: 1,
		}},
	})
	if err != nil || !response.GetAccepted() {
		t.Fatalf("heartbeat not accepted: %v, %v", response, err)
	}
}

func attachTestGateway(t *testing.T, client controlplanev1.ControlPlaneAPIClient) (*gateway.Poller, *gateway.Router) {
	t.Helper()
	router, err := gateway.NewRouter("eu")
	if err != nil {
		t.Fatal(err)
	}
	poller := gateway.NewPoller(client, router, "gw-eu")
	if err := poller.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	return poller, router
}

func heartbeatAge(t *testing.T, api *cpapi.Server) (float64, bool) {
	t.Helper()
	var metrics bytes.Buffer
	if err := api.Metrics().Render(&metrics); err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(metrics.String(), "\n") {
		if sample, ok := strings.CutPrefix(line, cpmetrics.HeartbeatAge+`{node_id="eu-1",region="eu"} `); ok {
			age, err := strconv.ParseFloat(sample, 64)
			if err != nil {
				t.Fatal(err)
			}
			return age, true
		}
	}
	return 0, false
}
