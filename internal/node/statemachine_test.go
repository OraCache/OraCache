package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"go.etcd.io/raft/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timeout: %s", what)
}

// smallStoreConfig keeps exactly two 100-byte keys, so eviction is easy to trigger.
func smallStoreConfig() store.Config {
	return store.Config{MaxVersions: 2, MaxValueBytes: 100, MaxBytes: 2 * (64 + 3 + 2*(32+100))}
}

func newSM(t *testing.T) (*node.StateMachine, *store.Store) {
	t.Helper()
	s, err := store.New(smallStoreConfig())
	if err != nil {
		t.Fatal(err)
	}
	return node.NewStateMachine(s, &replication.State{}), s
}

func TestStateMachineMapsStoreResults(t *testing.T) {
	ctx := context.Background()
	sm, _ := newSM(t)
	zero, one := uint64(0), uint64(1)

	if g, _ := sm.Get(ctx, &pb.GetRequest{Key: "k"}); g.Status != pb.GetStatus_GET_STATUS_MISS {
		t.Fatalf("miss: %v", g)
	}
	// expected_rev 0 means "key must not exist".
	p, err := sm.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("a"), ExpectedRev: &zero})
	if err != nil || p.Status != pb.PutStatus_PUT_STATUS_OK || p.Rev != 1 {
		t.Fatalf("put: %v %v", p, err)
	}
	if p, _ = sm.Put(ctx, &pb.PutRequest{Key: "k", ExpectedRev: &zero}); p.Status != pb.PutStatus_PUT_STATUS_CONFLICT || p.Rev != 1 {
		t.Fatalf("conflict must report the latest rev: %v", p)
	}
	if p, _ = sm.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("b"), ExpectedRev: &one}); p.Rev != 2 {
		t.Fatalf("put 2: %v", p)
	}
	if p, _ = sm.Put(ctx, &pb.PutRequest{Key: "k", Data: bytes.Repeat([]byte("x"), 101)}); p.Status != pb.PutStatus_PUT_STATUS_TOO_LARGE {
		t.Fatalf("too large: %v", p)
	}
	g, _ := sm.Get(ctx, &pb.GetRequest{Key: "k", Rev: 1})
	if g.Status != pb.GetStatus_GET_STATUS_HIT || string(g.Data) != "a" || g.LatestRev != 2 {
		t.Fatalf("old version: %v", g)
	}
	if g, _ = sm.Get(ctx, &pb.GetRequest{Key: "k", Rev: 7}); g.Status != pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND || g.LatestRev != 2 {
		t.Fatalf("version not found: %v", g)
	}
	if d, _ := sm.Delete(ctx, &pb.DeleteRequest{Key: "k", Rev: 2}); d.Status != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete one version: %v", d)
	}
	if d, _ := sm.Delete(ctx, &pb.DeleteRequest{Key: "k", Rev: 2}); d.Status != pb.DeleteStatus_DELETE_STATUS_NOT_FOUND {
		t.Fatalf("repeat delete: %v", d)
	}
	g, err = sm.Get(ctx, &pb.GetRequest{Key: "k"})
	if err != nil || g.GetStatus() != pb.GetStatus_GET_STATUS_MISS || g.LatestRev != 2 {
		t.Fatalf("missing latest: %v %v", g, err)
	}
	for _, stale := range []uint64{0, 1} {
		p, err = sm.Put(ctx, &pb.PutRequest{Key: "k", ExpectedRev: &stale})
		if err != nil || p.GetStatus() != pb.PutStatus_PUT_STATUS_CONFLICT || p.Rev != g.LatestRev {
			t.Fatalf("CAS %d: %v %v", stale, p, err)
		}
	}
	p, err = sm.Put(ctx, &pb.PutRequest{Key: "k", ExpectedRev: &g.LatestRev})
	if err != nil || p.GetStatus() != pb.PutStatus_PUT_STATUS_OK || p.Rev != 3 {
		t.Fatalf("refill: %v %v", p, err)
	}
	for _, call := range []func() error{
		func() error { _, err := sm.Get(ctx, &pb.GetRequest{}); return err },
		func() error { _, err := sm.Put(ctx, &pb.PutRequest{}); return err },
		func() error { _, err := sm.Delete(ctx, &pb.DeleteRequest{}); return err },
	} {
		if status.Code(call()) != codes.InvalidArgument {
			t.Fatal("empty key must be InvalidArgument")
		}
	}
}

// TestReadsDoNotDiverge shows why the adapter must not promote on Get: one
// replica serving reads would otherwise evict a different key than the others.
func TestReadsDoNotChangeEvictionOrder(t *testing.T) {
	ctx := context.Background()
	val := bytes.Repeat([]byte("x"), 100)
	apply := func(sm *node.StateMachine, reads bool) {
		for _, k := range []string{"a", "b", "c", "d"} {
			if _, err := sm.Put(ctx, &pb.PutRequest{Key: k, Data: val}); err != nil {
				t.Fatal(err)
			}
			if reads { // the "leader" is read from constantly; followers never
				for _, rk := range []string{"a", "b"} {
					_, _ = sm.Get(ctx, &pb.GetRequest{Key: rk})
				}
			}
		}
	}
	reader, readerStore := newSM(t)
	quiet, quietStore := newSM(t)
	apply(reader, true)
	apply(quiet, false)
	a, _ := readerStore.Checkpoint()
	b, _ := quietStore.Checkpoint()
	if !bytes.Equal(a, b) {
		t.Fatalf("reads changed replicated state:\n%s\n%s", a, b)
	}

	// Control: the store's promoting Get does diverge, which is the bug avoided.
	promoted, promotedStore := newSM(t)
	for _, k := range []string{"a", "b", "c"} {
		_, _ = promoted.Put(ctx, &pb.PutRequest{Key: k, Data: val})
		promotedStore.Get("a", 0)
	}
	plain, plainStore := newSM(t)
	for _, k := range []string{"a", "b", "c"} {
		_, _ = plain.Put(ctx, &pb.PutRequest{Key: k, Data: val})
	}
	x, _ := promotedStore.Checkpoint()
	y, _ := plainStore.Checkpoint()
	if bytes.Equal(x, y) {
		t.Fatal("control: expected the promoting Get to change eviction")
	}
}

type memCluster struct {
	network *shardraft.MemoryNetwork
	nodes   []*shardraft.Instance
	stores  []*store.Store
}

func newMemCluster(t *testing.T) *memCluster {
	t.Helper()
	return newMemClusterWithTTL(t, 0)
}

func newMemClusterWithTTL(t *testing.T, ttl time.Duration) *memCluster {
	t.Helper()
	return newMemClusterWithOptions(t, smallStoreConfig(), ttl, nil)
}

func newMemClusterWithStoreConfig(t *testing.T, cfg store.Config) *memCluster {
	t.Helper()
	return newMemClusterWithOptions(t, cfg, 0, nil)
}

func newMemClusterWith(t *testing.T, wrap func(int, *node.StateMachine) shardraft.StateMachine) *memCluster {
	t.Helper()
	return newMemClusterWithOptions(t, smallStoreConfig(), 0, wrap)
}

func newMemClusterWithOptions(t *testing.T, cfg store.Config, ttl time.Duration, wrap func(int, *node.StateMachine) shardraft.StateMachine) *memCluster {
	t.Helper()
	c := &memCluster{network: shardraft.NewMemoryNetwork()}
	peers := []shardraft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	for i := range peers {
		s, err := store.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		sm := node.NewStateMachine(s, &replication.State{})
		var machine shardraft.StateMachine = sm
		if wrap != nil {
			machine = wrap(i, sm)
		}
		inst, err := shardraft.NewInstance(shardraft.Config{
			RegionID: "r", ShardID: 1, GroupID: "r/s1/test", PeerID: peers[i].ID, Peers: peers,
			TickInterval: 10 * time.Millisecond, ElectionTicks: 15, HeartbeatTicks: 1,
			RequestTimeout: 3 * time.Second, SendTimeout: 100 * time.Millisecond, SnapshotEntries: 8, RetainEntries: new(uint64),
			Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
			TTL:    ttl,
		}, machine, c.network)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.network.Register(inst); err != nil {
			t.Fatal(err)
		}
		c.nodes, c.stores = append(c.nodes, inst), append(c.stores, s)
	}
	for _, inst := range c.nodes {
		done := make(chan error, 1)
		go func() { done <- inst.Run(context.Background()) }()
		t.Cleanup(func() { inst.Close(); <-done })
	}
	return c
}

func (c *memCluster) leader(t *testing.T) *shardraft.Instance {
	t.Helper()
	var l *shardraft.Instance
	eventually(t, "leader", func() bool {
		for _, n := range c.nodes {
			if s := n.Status(); s.Running && s.Ready && s.Role == "StateLeader" {
				l = n
				return true
			}
		}
		return false
	})
	return l
}

func (c *memCluster) converged(want []byte) bool {
	for _, s := range c.stores {
		got, _ := s.Checkpoint()
		if !bytes.Equal(got, want) {
			return false
		}
	}
	return true
}

// TestReplicatedStoresStayIdentical drives evicting writes plus strict leader
// reads through real Raft instances and requires byte-identical store
// checkpoints on all replicas (versions, sequence, LRU order).
func TestReplicatedStoresStayIdentical(t *testing.T) {
	ctx := context.Background()
	c := newMemCluster(t)
	leader := c.leader(t)
	val := bytes.Repeat([]byte("x"), 100)
	for i := 0; i < 15; i++ {
		if _, err := leader.Put(ctx, &pb.PutRequest{Key: fmt.Sprintf("k%d", i%5), Data: val}); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"k0", "k1", "k4"} {
			if _, err := leader.Get(ctx, &pb.GetRequest{Key: k}); err != nil {
				t.Fatal(err)
			}
		}
	}
	want, _ := c.stores[leader.Status().PeerID-1].Checkpoint()
	eventually(t, "all stores identical", func() bool { return c.converged(want) })
	if !strings.Contains(string(want), `"seq":15`) {
		t.Fatalf("unexpected checkpoint: %s", want)
	}
}

func TestFixedRaftRejectsDifferentStoreSettings(t *testing.T) {
	config := func(cfg store.Config) string {
		s, err := store.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		machine, ok := any(node.NewStateMachine(s, &replication.State{})).(shardraft.ConfiguredStateMachine)
		if !ok {
			t.Fatal("fixed routing has no Raft settings check")
		}
		return machine.RaftConfig()
	}
	base := config(store.Config{})
	if base != config(store.Config{StaleVersionPolicy: store.RejectStale}) ||
		base == config(store.Config{StaleVersionPolicy: store.IgnoreStale}) ||
		base == config(store.Config{MaxVersions: 1}) {
		t.Fatal("Raft peers must agree on effective version policy and limits")
	}
}

func TestRaftAutoVersionFollowsStoredVersion(t *testing.T) {
	leader := newMemClusterWithStoreConfig(t, smallStoreConfig()).leader(t)
	future := time.Now().Add(time.Hour).UnixNano()
	first, err := leader.Put(t.Context(), &pb.PutRequest{Key: "clock", Data: []byte("a"), Version: &future})
	if err != nil || first.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(first, err)
	}
	p, err := leader.Put(t.Context(), &pb.PutRequest{Key: "clock", Data: []byte("b"), ExpectedRev: &first.Rev})
	if err != nil || p.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(p, err)
	}
	got, err := leader.Get(t.Context(), &pb.GetRequest{Key: "clock"})
	if err != nil || got.GetVersion() <= future || got.GetRev() != p.Rev {
		t.Fatal(got, err)
	}
}

func TestRaftAssignsAndReplicatesPutVersions(t *testing.T) {
	for _, policy := range []store.StaleVersionPolicy{store.RejectStale, store.KeepHistory} {
		t.Run(string(policy), func(t *testing.T) { testRaftTimestampVersions(t, policy) })
	}
}

func testRaftTimestampVersions(t *testing.T, policy store.StaleVersionPolicy) {
	t.Helper()
	ctx := t.Context()
	cfg := smallStoreConfig()
	cfg.StaleVersionPolicy = policy
	cluster := newMemClusterWithStoreConfig(t, cfg)
	leader := cluster.leader(t)
	seed, err := leader.Put(ctx, &pb.PutRequest{Key: "clock", Data: []byte("auto")})
	if err != nil || seed.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(seed, err)
	}
	source := cluster.stores[leader.Status().PeerID-1]
	stamped := source.Peek("clock", seed.GetRev()).Version.Timestamp
	if stamped == nil || *stamped != 1 {
		t.Fatalf("bad initial version: %v", stamped)
	}
	zero := int64(0)
	batch, err := leader.BatchPut(ctx, &pb.BatchPutRequest{Items: []*pb.PutRequest{
		{Key: "explicit", Version: &zero, Data: []byte("explicit zero")},
		{Key: "clock", Data: []byte("next"), ExpectedRev: &seed.Rev},
		{Key: "clock", Data: []byte("again")},
	}})
	if err != nil || len(batch.GetItems()) != 3 {
		t.Fatal(batch, err)
	}
	for _, item := range batch.Items {
		if item.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatal(batch)
		}
	}
	explicit := source.Peek("explicit", 0).Version.Timestamp
	clock := source.Versions("clock")
	if explicit == nil || *explicit != 0 || len(clock) != 2 || clock[0].Timestamp == nil || clock[1].Timestamp == nil || *clock[1].Timestamp <= *clock[0].Timestamp || *clock[0].Timestamp <= *stamped {
		t.Fatalf("wrong timestamps, explicit=%v clock=%+v", explicit, clock)
	}
	checkpoint, err := source.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "replicas converge including assigned and explicit timestamps", func() bool { return cluster.converged(checkpoint) })
}

func TestRaftIgnoreStaleAssignsIdenticalVersions(t *testing.T) {
	ctx := t.Context()
	cluster := newMemClusterWithStoreConfig(t, store.Config{StaleVersionPolicy: store.IgnoreStale})
	leader := cluster.leader(t)
	var expected uint64
	for range 30 {
		result, err := leader.Put(ctx, &pb.PutRequest{Key: "key", Data: []byte("seed"), ExpectedRev: &expected})
		if err != nil || result.GetStatus() != pb.PutStatus_PUT_STATUS_OK || result.GetRev() != expected+1 {
			t.Fatal(result, err)
		}
		expected = result.GetRev()
	}
	below, above := int64(20), int64(50)
	result, err := leader.Put(ctx, &pb.PutRequest{Key: "key", Data: []byte("below"), ExpectedRev: &expected, Version: &below})
	if err != nil || result.GetStatus() != pb.PutStatus_PUT_STATUS_OK || result.GetRev() != 31 {
		t.Fatal(result, err)
	}
	conflict, err := leader.Put(ctx, &pb.PutRequest{Key: "key", Data: []byte("wrong CAS"), ExpectedRev: &expected})
	if err != nil || conflict.GetStatus() != pb.PutStatus_PUT_STATUS_CONFLICT || conflict.GetRev() != 31 {
		t.Fatal(conflict, err)
	}
	batch, err := leader.BatchPut(ctx, &pb.BatchPutRequest{Items: []*pb.PutRequest{
		{Key: "key", Data: []byte("above"), Version: &above},
		{Key: "key", Data: []byte("omitted")},
	}})
	if err != nil || len(batch.GetItems()) != 2 {
		t.Fatal(batch, err)
	}
	for index, item := range batch.Items {
		if item.GetStatus() != pb.PutStatus_PUT_STATUS_OK || item.GetRev() != uint64(32+index) {
			t.Fatal(batch)
		}
	}
	source := cluster.stores[leader.Status().PeerID-1]
	versions := source.Versions("key")
	if len(versions) != 3 {
		t.Fatal(versions)
	}
	for index, version := range versions {
		if version.Timestamp == nil || *version.Timestamp != int64(31+index) || version.Rev != uint64(31+index) {
			t.Fatal(versions)
		}
	}
	checkpoint, err := source.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "replicas converge with logical versions", func() bool { return cluster.converged(checkpoint) })
}

func TestFrozenCheckpointKeepsVersionHistoryAndTombstone(t *testing.T) {
	cfg := store.Config{StaleVersionPolicy: store.KeepHistory}
	source, err := store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	put := func(key string, version int64) {
		t.Helper()
		result, err := source.PutVersioned(key, []byte(fmt.Sprint(version)), nil, &version)
		if err != nil || result.Status != store.PutOK {
			t.Fatal(result, err)
		}
	}
	put("history", 30)
	put("history", 10)
	put("history", 20)
	put("deleted", 50)
	source.Delete("deleted", 0)
	machine := node.NewStateMachine(source, &replication.State{})
	encode := machine.CaptureCheckpoint()
	put("history", 40)
	source.Delete("history", 3)
	put("deleted", 60)

	var checkpoint bytes.Buffer
	if err := encode(t.Context(), &checkpoint); err != nil {
		t.Fatal(err)
	}
	restored, err := store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Restore(checkpoint.Bytes()); err != nil {
		t.Fatal(err)
	}
	versions, maximum := restored.VersionState("history")
	if len(versions) != 3 || maximum == nil || *maximum != 30 {
		t.Fatal(versions, maximum)
	}
	for index, expectedVersion := range []int64{10, 20, 30} {
		version := versions[index]
		if version.Timestamp == nil || *version.Timestamp != expectedVersion || string(version.Data) != fmt.Sprint(expectedVersion) {
			t.Fatal(versions)
		}
	}
	if versions, maximum := restored.VersionState("deleted"); len(versions) != 0 || maximum == nil || *maximum != 50 {
		t.Fatal(versions, maximum)
	}
}

func TestLaggingFollowerRestoresStoreSnapshot(t *testing.T) {
	ctx := context.Background()
	c := newMemCluster(t)
	leader := c.leader(t)
	lagID := uint64(1)
	if leader.Status().PeerID == lagID {
		lagID = 2
	}
	group := leader.Status().GroupID
	for _, n := range c.nodes {
		if id := n.Status().PeerID; id != lagID {
			c.network.Cut(group, lagID, id, true)
		}
	}
	val := bytes.Repeat([]byte("y"), 100)
	for i := 0; i < 30; i++ {
		if _, err := leader.Put(ctx, &pb.PutRequest{Key: fmt.Sprintf("k%d", i%4), Data: val}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "leader compacted its log beyond the lagging follower", func() bool {
		return leader.Status().SnapshotIndex > c.nodes[lagID-1].Status().AppliedIndex
	})
	for _, n := range c.nodes {
		if id := n.Status().PeerID; id != lagID {
			c.network.Cut(group, lagID, id, false)
		}
	}
	want, _ := c.stores[leader.Status().PeerID-1].Checkpoint()
	eventually(t, "lagging store equals leader store after snapshot", func() bool {
		got, _ := c.stores[lagID-1].Checkpoint()
		return bytes.Equal(got, want)
	})
	// The restored replica continues deterministically: new writes keep it identical.
	if _, err := leader.Put(ctx, &pb.PutRequest{Key: "after", Data: val}); err != nil {
		t.Fatal(err)
	}
	want, _ = c.stores[leader.Status().PeerID-1].Checkpoint()
	eventually(t, "identical after post-snapshot write", func() bool { return c.converged(want) })
}

func TestPublicWritesReceiveExpirationDeadlines(t *testing.T) {
	const ttl = 30 * time.Second

	ctx := context.Background()
	c := newMemClusterWithTTL(t, ttl)
	leader := c.leader(t)

	putBefore := time.Now().Add(ttl).UnixMilli()
	put, err := leader.Put(ctx, &pb.PutRequest{
		Key:  "a",
		Data: []byte("one"),
	})
	putAfter := time.Now().Add(ttl).UnixMilli()

	if err != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatalf("put: %v, %v", put, err)
	}

	batchBefore := time.Now().Add(ttl).UnixMilli()
	batch, err := leader.BatchPut(ctx, &pb.BatchPutRequest{
		Items: []*pb.PutRequest{
			{Key: "b", Data: []byte("two")},
			{Key: "c", Data: []byte("three")},
		},
	})
	batchAfter := time.Now().Add(ttl).UnixMilli()

	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Items) != 2 {
		t.Fatalf("batch response: %v", batch)
	}
	for _, item := range batch.Items {
		if item.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("batch item: %v", item)
		}
	}

	leaderStore := c.stores[int(leader.Status().PeerID)-1]
	checkpoint, err := leaderStore.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "public write deadlines converge", func() bool {
		return c.converged(checkpoint)
	})

	var saved struct {
		Keys []struct {
			Key       string `json:"key"`
			ExpiresAt int64  `json:"expires_at"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(checkpoint, &saved); err != nil {
		t.Fatal(err)
	}

	deadlines := make(map[string]int64)
	for _, key := range saved.Keys {
		deadlines[key.Key] = key.ExpiresAt
	}
	if len(deadlines) != 3 {
		t.Fatalf("expected three keys: %v", deadlines)
	}

	if deadline := deadlines["a"]; deadline < putBefore || deadline > putAfter {
		t.Fatalf("Put deadline %d outside [%d, %d]", deadline, putBefore, putAfter)
	}
	for _, key := range []string{"b", "c"} {
		deadline := deadlines[key]
		if deadline < batchBefore || deadline > batchAfter {
			t.Fatalf(
				"BatchPut key %q deadline %d outside [%d, %d]",
				key, deadline, batchBefore, batchAfter,
			)
		}
	}
	if deadlines["b"] != deadlines["c"] {
		t.Fatal("one BatchPut received different deadlines")
	}

	expired, err := leader.Expire(ctx, &spb.ExpireRequest{
		CutoffUnixMs: putBefore - 1,
		Limit:        10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(expired.ExpiredKeys) != 0 {
		t.Fatalf("keys expired too early: %v", expired.ExpiredKeys)
	}
}
