package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"testing"
	"time"

	"github.com/OraCache/oracache/internal/replication"

	cpb "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/statestore"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type regionTestGroup struct {
	t           *testing.T
	ctx         context.Context
	nodes       [3]*node.Node
	clients     [3]pb.CacheGatewayClient
	grpc, raft  [3]net.Listener
	done        [3]chan error
	stopped     [3]bool
	cpAddr      string
	storeConfig store.Config
	ttl         time.Duration

	snapshotEntries [3]uint64
	retainEntries   *uint64
}

func newRegionGroup(t *testing.T, ctx context.Context) *regionTestGroup {
	g := &regionTestGroup{t: t, ctx: ctx, snapshotEntries: [3]uint64{4, 4, 4}}
	for i := range g.nodes {
		g.grpc[i], g.raft[i] = storageListen(t), storageListen(t)
	}
	return g
}

func (g *regionTestGroup) configure(region string, cfg replication.Config) {
	g.t.Helper()
	var peers []node.Peer
	for i := range g.nodes {
		peers = append(peers, node.Peer{ID: uint64(i + 1), NodeID: fmt.Sprintf("%s-%d", region, i), ClientAddr: g.grpc[i].Addr().String(), RaftURL: "http://" + g.raft[i].Addr().String() + "/raft"})
	}
	for i := range g.nodes {
		n, err := node.New(node.Config{
			NodeID: peers[i].NodeID, Region: region, GroupID: region + "/0/test", PeerID: peers[i].ID, Peers: peers,
			Store: g.storeConfig, TTL: g.ttl, GRPCListener: g.grpc[i], RaftListener: g.raft[i],
			Replication: cfg, CPAddr: g.cpAddr, ConfigPullInterval: 20 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
			SnapshotEntries: g.snapshotEntries[i], RetainEntries: g.retainEntries,
			TickInterval: 20 * time.Millisecond, RequestTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			g.t.Fatal(err)
		}
		g.nodes[i] = n
		conn, err := grpc.NewClient(peers[i].ClientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			g.t.Fatal(err)
		}
		g.clients[i] = pb.NewCacheGatewayClient(conn)
		g.t.Cleanup(func() { _ = conn.Close() })
	}
	g.t.Cleanup(func() {
		for i := range g.nodes {
			g.stop(i)
		}
	})
}

func TestCrossRegionReplicationDiscoversAddressesFromGetConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, b := newRegionGroup(t, ctx), newRegionGroup(t, ctx)
	cpListener := storageListen(t)
	cpStore := statestore.NewMemory()
	config := &cpconfig.Config{Revision: 1, PartitionCount: 1, Regions: []cpconfig.Region{{ID: "a", Role: cpconfig.RegionRoleMaster}, {ID: "b", Role: cpconfig.RegionRoleSlave}}}
	for _, group := range []struct {
		name string
		g    *regionTestGroup
	}{{"a", a}, {"b", b}} {
		assignment := cpconfig.PartitionAssignment{Region: group.name, PartitionID: 0, LeaderNodeID: group.name + "-0"}
		for i := range group.g.nodes {
			id := fmt.Sprintf("%s-%d", group.name, i)
			address := group.g.grpc[i].Addr().String()
			if group.name == "b" {
				address = "127.0.0.1:1"
			}
			config.Nodes = append(config.Nodes, cpconfig.Node{ID: id, Region: group.name, Address: address})
			assignment.ReplicaNodeIDs = append(assignment.ReplicaNodeIDs, id)
		}
		config.Partitions = append(config.Partitions, assignment)
	}
	if err := cpStore.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	cpb.RegisterControlPlaneAPIServer(server, cpapi.New(cpStore, cpapi.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))))
	go func() { _ = server.Serve(cpListener) }()
	defer server.Stop()
	a.cpAddr, b.cpAddr = cpListener.Addr().String(), cpListener.Addr().String()
	a.configure("a", replication.Config{TargetRegions: []string{"b"}})
	b.configure("b", replication.Config{SourceRegion: "a", SourceGroupID: "a/0/test"})
	for i := range a.nodes {
		a.start(i)
		b.start(i)
	}
	source, dest := a.leader(), b.leader()
	eventuallyReplication(t, ctx, func() bool {
		h, exists, err := cpStore.Heartbeat(ctx, fmt.Sprintf("a-%d", source))
		return err == nil && exists && h.ConfigRevision == 1
	})
	put, err := a.clients[source].Put(ctx, &pb.PutRequest{Key: "from-cp", Data: []byte("first")})
	if err != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(put, err)
	}
	missing, err := b.clients[dest].Get(ctx, &pb.GetRequest{Key: "from-cp"})
	if err != nil || missing.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
		t.Fatal("sender used an address not supplied by CP", missing, err)
	}
	updated := config.Clone()
	updated.Revision++
	for i := range b.nodes {
		updated.Nodes[3+i].Address = b.grpc[i].Addr().String()
	}
	if err := cpStore.ApplyConfig(ctx, updated); err != nil {
		t.Fatal(err)
	}
	eventuallyReplication(t, ctx, func() bool {
		got, err := b.clients[dest].Get(ctx, &pb.GetRequest{Key: "from-cp", Rev: put.Rev})
		return err == nil && got.GetRev() == put.Rev && string(got.Data) == "first"
	})
	b.stop(dest)
	dest = b.leader()
	put, err = a.clients[source].Put(ctx, &pb.PutRequest{Key: "from-cp", Data: []byte("second")})
	if err != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(put, err)
	}
	eventuallyReplication(t, ctx, func() bool {
		got, err := b.clients[dest].Get(ctx, &pb.GetRequest{Key: "from-cp", Rev: put.Rev})
		return err == nil && got.GetRev() == put.Rev && string(got.Data) == "second"
	})
	server.Stop()
	deleted, err := a.clients[source].Delete(ctx, &pb.DeleteRequest{Key: "from-cp"})
	if err != nil || deleted.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatal(deleted, err)
	}
	eventuallyReplication(t, ctx, func() bool {
		got, err := b.clients[dest].Get(ctx, &pb.GetRequest{Key: "from-cp"})
		return err == nil && got.GetStatus() == pb.GetStatus_GET_STATUS_MISS
	})
}

func (g *regionTestGroup) start(i int) {
	g.done[i] = make(chan error, 1)
	go func() { g.done[i] <- g.nodes[i].Run(g.ctx) }()
}

func (g *regionTestGroup) stop(i int) {
	if g.stopped[i] {
		return
	}
	g.stopped[i] = true
	g.nodes[i].Close()
	if g.done[i] != nil {
		if err := <-g.done[i]; err != nil {
			g.t.Error(err)
		}
	}
}

func (g *regionTestGroup) leader() int {
	g.t.Helper()
	found := -1
	eventuallyReplication(g.t, g.ctx, func() bool {
		for i, n := range g.nodes {
			s := n.Status()
			if !g.stopped[i] && s.Running && s.Ready && s.Role == "StateLeader" {
				found = i
				return true
			}
		}
		return false
	})
	return found
}

func eventuallyReplication(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("replication condition not reached", ctx.Err())
		}
	}
}

func TestCrossRegionReplicationBacklogSnapshotsAndLeaderChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, b, c := newRegionGroup(t, ctx), newRegionGroup(t, ctx), newRegionGroup(t, ctx)
	// Force a Raft snapshot without padding the WAN backlog to exceed default log retention.
	a.retainEntries = new(uint64)
	// A nonzero snapshot index on the late peer must come from an install, not local replay.
	a.snapshotEntries[2] = math.MaxUint64
	b.storeConfig = store.Config{MaxVersions: 4, MaxBytes: 2 * store.DefaultMaxBytes}
	cpListener := storageListen(t)
	cpStore := statestore.NewMemory()
	config := &cpconfig.Config{Revision: 1, PartitionCount: 1, Regions: []cpconfig.Region{
		{ID: "a", Role: cpconfig.RegionRoleMaster},
		{ID: "b", Role: cpconfig.RegionRoleSlave},
		{ID: "c", Role: cpconfig.RegionRoleSlave},
	}}
	for _, group := range []struct {
		name string
		g    *regionTestGroup
	}{{"a", a}, {"b", b}, {"c", c}} {
		assignment := cpconfig.PartitionAssignment{Region: group.name, PartitionID: 0, LeaderNodeID: group.name + "-0"}
		for i := range group.g.nodes {
			id := fmt.Sprintf("%s-%d", group.name, i)
			config.Nodes = append(config.Nodes, cpconfig.Node{ID: id, Region: group.name, Address: group.g.grpc[i].Addr().String()})
			assignment.ReplicaNodeIDs = append(assignment.ReplicaNodeIDs, id)
		}
		config.Partitions = append(config.Partitions, assignment)
	}
	if err := cpStore.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	cpb.RegisterControlPlaneAPIServer(server, cpapi.New(cpStore, cpapi.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))))
	go func() { _ = server.Serve(cpListener) }()
	defer server.Stop()
	a.cpAddr, b.cpAddr, c.cpAddr = cpListener.Addr().String(), cpListener.Addr().String(), cpListener.Addr().String()
	a.configure("a", replication.Config{TargetRegions: []string{"b", "c"}})
	b.configure("b", replication.Config{SourceRegion: "a", SourceGroupID: "a/0/test"})
	c.configure("c", replication.Config{SourceRegion: "a", SourceGroupID: "a/0/test"})
	for i := range c.nodes {
		c.start(i)
	}
	a.start(0)
	a.start(1)
	first := a.leader()
	eventuallyReplication(t, ctx, func() bool {
		for i := 0; i < 2; i++ {
			h, exists, err := cpStore.Heartbeat(ctx, fmt.Sprintf("a-%d", i))
			if err != nil || !exists || h.ConfigRevision != 1 {
				return false
			}
		}
		return true
	})
	beforeWrites := a.nodes[first].Status().AppliedIndex
	var revisions [6]uint64
	for i := range revisions {
		out, err := a.clients[first].Put(ctx, &pb.PutRequest{Key: "k", Data: fmt.Append(nil, i)})
		if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatal(out, err)
		}
		revisions[i] = out.Rev
	}
	eventuallyReplication(t, ctx, func() bool { return a.nodes[first].Status().SnapshotIndex > beforeWrites })
	cLeader := c.leader()
	eventuallyReplication(t, ctx, func() bool {
		got, err := c.clients[cLeader].Get(ctx, &pb.GetRequest{Key: "k"})
		return err == nil && got.GetRev() == revisions[5]
	})
	put, err := a.clients[first].Put(ctx, &pb.PutRequest{Key: "delete-while-b-is-down"})
	if err != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(put, err)
	}
	eventuallyReplication(t, ctx, func() bool {
		got, err := c.clients[cLeader].Get(ctx, &pb.GetRequest{Key: "delete-while-b-is-down"})
		return err == nil && got.GetStatus() == pb.GetStatus_GET_STATUS_HIT
	})
	a.start(2)
	eventuallyReplication(t, ctx, func() bool {
		return a.nodes[2].Status().SnapshotIndex > beforeWrites && a.nodes[2].Store().Peek("k", 0).LatestRev == revisions[5]
	})
	a.stop(first)
	next := a.leader()
	deleted, err := a.clients[next].Delete(ctx, &pb.DeleteRequest{Key: "delete-while-b-is-down"})
	if err != nil || deleted.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatal(deleted, err)
	}
	eventuallyReplication(t, ctx, func() bool {
		got, err := c.clients[cLeader].Get(ctx, &pb.GetRequest{Key: "delete-while-b-is-down"})
		return err == nil && got.GetStatus() == pb.GetStatus_GET_STATUS_MISS
	})
	for i := range b.nodes {
		b.start(i)
	}
	dest := b.leader()
	eventuallyReplication(t, ctx, func() bool {
		for _, n := range b.nodes {
			for _, rev := range revisions[3:] {
				if n.Store().Peek("k", rev).Status != store.GetHit {
					return false
				}
			}
		}
		return true
	})
	if _, err := b.clients[dest].Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("illegal")}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("destination accepted client write", err)
	}
	if _, err := a.clients[next].Delete(ctx, &pb.DeleteRequest{Key: "k", Rev: revisions[4]}); err != nil {
		t.Fatal(err)
	}
	eventuallyReplication(t, ctx, func() bool {
		for _, n := range b.nodes {
			if n.Store().Peek("k", revisions[4]).Status != store.GetVersionNotFound {
				return false
			}
		}
		return true
	})
	b.stop(dest)
	_ = b.leader()
	out, err := a.clients[next].Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("after-destination-election")})
	if err != nil {
		t.Fatal(err)
	}
	eventuallyReplication(t, ctx, func() bool {
		for i, n := range b.nodes {
			if !b.stopped[i] && n.Store().Peek("k", 0).LatestRev != out.Rev {
				return false
			}
		}
		return true
	})
	eventuallyReplication(t, ctx, func() bool {
		got, err := c.clients[cLeader].Get(ctx, &pb.GetRequest{Key: "k"})
		return err == nil && got.GetRev() == out.Rev
	})
	got, err := b.clients[b.leader()].Get(ctx, &pb.GetRequest{Key: "delete-while-b-is-down"})
	if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
		t.Fatal(got, err)
	}
	if _, err := a.clients[next].Delete(ctx, &pb.DeleteRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	eventuallyReplication(t, ctx, func() bool {
		for i, n := range b.nodes {
			if !b.stopped[i] && n.Store().Peek("k", 0).Status != store.GetMiss {
				return false
			}
		}
		return true
	})
}

func TestCrossRegionReplicationEvictsKeysWithLargerDestination(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, b := newRegionGroup(t, ctx), newRegionGroup(t, ctx)
	// Three small versioned entries fit; a large one leaves room for just one small entry.
	a.storeConfig = store.Config{MaxVersions: 1, MaxBytes: 500, MaxValueBytes: 256}
	cpListener := storageListen(t)
	cpStore := statestore.NewMemory()
	config := &cpconfig.Config{Revision: 1, PartitionCount: 1, Regions: []cpconfig.Region{{ID: "a", Role: cpconfig.RegionRoleMaster}, {ID: "b", Role: cpconfig.RegionRoleSlave}}}
	for _, group := range []struct {
		name string
		g    *regionTestGroup
	}{{"a", a}, {"b", b}} {
		assignment := cpconfig.PartitionAssignment{Region: group.name, PartitionID: 0, LeaderNodeID: group.name + "-0"}
		for i := range group.g.nodes {
			id := fmt.Sprintf("%s-%d", group.name, i)
			config.Nodes = append(config.Nodes, cpconfig.Node{ID: id, Region: group.name, Address: group.g.grpc[i].Addr().String()})
			assignment.ReplicaNodeIDs = append(assignment.ReplicaNodeIDs, id)
		}
		config.Partitions = append(config.Partitions, assignment)
	}
	if err := cpStore.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	cpb.RegisterControlPlaneAPIServer(server, cpapi.New(cpStore, cpapi.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))))
	go func() { _ = server.Serve(cpListener) }()
	defer server.Stop()
	a.cpAddr, b.cpAddr = cpListener.Addr().String(), cpListener.Addr().String()
	a.configure("a", replication.Config{TargetRegions: []string{"b"}})
	b.configure("b", replication.Config{SourceRegion: "a", SourceGroupID: "a/0/test"})
	for i := range a.nodes {
		a.start(i)
		b.start(i)
	}
	source := a.leader()
	_ = b.leader()
	for _, key := range []string{"a", "b", "c"} {
		res, err := a.clients[source].Put(ctx, &pb.PutRequest{Key: key, Data: bytes.Repeat([]byte("x"), 10)})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatal(res, err)
		}
	}
	eventuallyReplication(t, ctx, func() bool {
		for _, n := range b.nodes {
			for _, key := range []string{"a", "b", "c"} {
				if n.Store().Peek(key, 0).Status != store.GetHit {
					return false
				}
			}
		}
		return true
	})
	data := bytes.Repeat([]byte("y"), 200)
	res, err := a.clients[source].Put(ctx, &pb.PutRequest{Key: "d", Data: data})
	if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(res, err)
	}
	a.stop(source)
	_ = a.leader()
	eventuallyReplication(t, ctx, func() bool {
		for _, group := range []*regionTestGroup{a, b} {
			for i, n := range group.nodes {
				if group.stopped[i] {
					continue
				}
				if n.Store().Peek("a", 0).Status != store.GetMiss || n.Store().Peek("b", 0).Status != store.GetMiss || n.Store().Peek("c", 0).Status != store.GetHit {
					return false
				}
				got := n.Store().Peek("d", 0)
				if got.Status != store.GetHit || got.LatestRev != res.Rev || !bytes.Equal(got.Version.Data, data) {
					return false
				}
			}
		}
		return true
	})
}

func TestCrossRegionReadsRefreshTTLAndLRUAcrossLeaderChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	const keyTTL = 5 * time.Second
	a, b := newRegionGroup(t, ctx), newRegionGroup(t, ctx)
	a.ttl = keyTTL
	a.storeConfig = store.Config{
		MaxVersions:   2,
		MaxValueBytes: 16,
		MaxBytes:      384, // Three versions and two watermarks fit, but not a third key.
	}
	b.storeConfig = a.storeConfig
	cpListener := storageListen(t)
	cpStore := statestore.NewMemory()
	config := &cpconfig.Config{
		Revision:       1,
		PartitionCount: 1,
		Regions: []cpconfig.Region{
			{ID: "a", Role: cpconfig.RegionRoleMaster},
			{ID: "b", Role: cpconfig.RegionRoleSlave},
		},
	}
	for _, group := range []struct {
		name string
		g    *regionTestGroup
	}{{"a", a}, {"b", b}} {
		assignment := cpconfig.PartitionAssignment{
			Region:       group.name,
			PartitionID:  0,
			GroupID:      group.name + "/0/test",
			LeaderNodeID: group.name + "-0",
		}
		for i := range group.g.nodes {
			id := fmt.Sprintf("%s-%d", group.name, i)
			config.Nodes = append(config.Nodes, cpconfig.Node{
				ID:      id,
				Region:  group.name,
				Address: group.g.grpc[i].Addr().String(),
			})
			assignment.ReplicaNodeIDs = append(assignment.ReplicaNodeIDs, id)
		}
		config.Partitions = append(config.Partitions, assignment)
	}
	if err := cpStore.ApplyConfig(ctx, config); err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	cpb.RegisterControlPlaneAPIServer(server, cpapi.New(
		cpStore,
		cpapi.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	))
	go func() { _ = server.Serve(cpListener) }()
	defer server.Stop()
	a.cpAddr = cpListener.Addr().String()
	b.cpAddr = a.cpAddr
	a.configure("a", replication.Config{TargetRegions: []string{"b"}})
	b.configure("b", replication.Config{
		SourceRegion:  "a",
		SourceGroupID: "a/0/test",
	})
	for i := range a.nodes {
		a.start(i)
		b.start(i)
	}
	source, dest := a.leader(), b.leader()
	eventuallyReplication(t, ctx, func() bool {
		for _, region := range []string{"a", "b"} {
			for i := 0; i < 3; i++ {
				h, exists, err := cpStore.Heartbeat(
					ctx, fmt.Sprintf("%s-%d", region, i),
				)
				if err != nil || !exists || h.ConfigRevision == 0 {
					return false
				}
			}
		}
		return true
	})
	type keyMetadata struct {
		Key       string `json:"key"`
		ExpiresAt int64  `json:"expires_at"`
	}
	metadata := func(n *node.Node) []keyMetadata {
		t.Helper()
		data, err := n.Store().Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		var view struct {
			Keys []keyMetadata `json:"keys"`
		}
		if err := json.Unmarshal(data, &view); err != nil {
			t.Fatal(err)
		}
		return view.Keys
	}
	put := func(key, value string) uint64 {
		t.Helper()
		res, err := a.clients[source].Put(ctx, &pb.PutRequest{
			Key: key, Data: []byte(value),
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %q: %v, %v", key, res, err)
		}
		return res.Rev
	}
	readOldVersion := func(rev uint64) {
		t.Helper()
		res, err := b.clients[dest].Get(ctx, &pb.GetRequest{
			Key: "a", Rev: rev,
		})
		if err != nil || res.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
			string(res.Data) != "old" {
			t.Fatalf("slave read: %v, %v", res, err)
		}
	}
	oldRev := put("a", "old")
	newRev := put("a", "new")
	put("b", "cold")
	eventuallyReplication(t, ctx, func() bool {
		for _, n := range b.nodes {
			if n.Store().Peek("a", oldRev).Status != store.GetHit ||
				n.Store().Peek("a", newRev).Status != store.GetHit ||
				n.Store().Peek("b", 0).Status != store.GetHit {
				return false
			}
		}
		return true
	})
	before := metadata(a.nodes[source])
	if len(before) != 2 || before[0].Key != "b" || before[1].Key != "a" {
		t.Fatalf("unexpected initial LRU: %+v", before)
	}
	originalDeadline := before[1].ExpiresAt
	coldDeadline := before[0].ExpiresAt
	eventuallyReplication(t, ctx, func() bool {
		return time.Now().Add(keyTTL).UnixMilli() > originalDeadline
	})
	readOldVersion(oldRev)
	eventuallyReplication(t, ctx, func() bool {
		for _, n := range a.nodes {
			keys := metadata(n)
			if len(keys) != 2 ||
				keys[0].Key != "a" ||
				keys[0].ExpiresAt <= originalDeadline ||
				keys[1].Key != "b" ||
				keys[1].ExpiresAt != coldDeadline {
				return false
			}
		}
		return true
	})
	for _, n := range b.nodes {
		for _, key := range metadata(n) {
			if key.ExpiresAt != 0 {
				t.Fatal("slave received TTL metadata")
			}
		}
	}
	put("c", "next")
	eventuallyReplication(t, ctx, func() bool {
		for _, group := range []*regionTestGroup{a, b} {
			for _, n := range group.nodes {
				if n.Store().Peek("b", 0).Status != store.GetMiss ||
					n.Store().Peek("a", oldRev).Status != store.GetHit ||
					n.Store().Peek("a", newRev).Status != store.GetHit ||
					n.Store().Peek("c", 0).Status != store.GetHit {
					return false
				}
			}
		}
		return true
	})
	if time.Now().UnixMilli() >= coldDeadline {
		t.Fatal("LRU verification took too long to distinguish it from TTL")
	}

	saved, err := a.nodes[source].Store().Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	eventuallyReplication(t, ctx, func() bool {
		for _, n := range a.nodes {
			data, err := n.Store().Checkpoint()
			if err != nil || !bytes.Equal(data, saved) {
				return false
			}
		}
		return true
	})

	a.stop(source)
	source = a.leader()
	got, err := a.nodes[source].Store().Checkpoint()
	if err != nil || !bytes.Equal(got, saved) {
		t.Fatal("leader change lost committed TTL/LRU state", err)
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	keepAliveUntil := time.Now().Add(2 * keyTTL)
	for time.Now().Before(keepAliveUntil) {
		readOldVersion(oldRev)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	for _, group := range []*regionTestGroup{a, b} {
		for i, n := range group.nodes {
			if group.stopped[i] {
				continue
			}
			if n.Store().Peek("a", oldRev).Status != store.GetHit ||
				n.Store().Peek("a", newRev).Status != store.GetHit {
				t.Fatal("slave reads did not preserve all versions")
			}
		}
	}
	eventuallyReplication(t, ctx, func() bool {
		for _, group := range []*regionTestGroup{a, b} {
			for i, n := range group.nodes {
				if !group.stopped[i] && n.Store().Stats().Keys != 0 {
					return false
				}
			}
		}
		return true
	})
}
