package sharding

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestBalancedPlansOnlyMoveRequiredBuckets(t *testing.T) {
	checkBalance := func(owners []string, n int) map[string]int {
		t.Helper()
		sizes := make(map[string]int)
		for _, owner := range owners {
			sizes[owner]++
		}
		if len(sizes) != n {
			t.Fatalf("want %d shards, got %v", n, sizes)
		}
		for _, size := range sizes {
			if size < int(count)/n || size > (int(count)+n-1)/n {
				t.Fatalf("unbalanced %v", sizes)
			}
		}
		return sizes
	}
	current := make([]string, count)
	for i := range current {
		current[i] = "1"
	}
	for n := 2; n <= int(count); n++ {
		added := fmt.Sprint(n)
		next, err := plan(current, added)
		if err != nil {
			t.Fatal(err)
		}
		if again, _ := plan(current, added); !slices.Equal(again, next) {
			t.Fatal("unstable addition")
		}
		if sizes := checkBalance(next, n); sizes[added] != int(count)/n {
			t.Fatalf("moved too many buckets: %v", sizes)
		}
		removed, err := planRemoval(next, "1")
		if err != nil {
			t.Fatal(err)
		}
		if again, _ := planRemoval(next, "1"); !slices.Equal(again, removed) {
			t.Fatal("unstable removal")
		}
		checkBalance(removed, n-1)
		for i, owner := range next {
			if owner != added && owner != current[i] {
				t.Fatal("addition moved a bucket between existing shards")
			}
			if removed[i] == "1" || owner != "1" && removed[i] != owner {
				t.Fatalf("removal moved bucket %d from %s to %s", i, owner, removed[i])
			}
		}
		current = next
	}
	if _, err := plan(current, "extra"); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
}

func testConfig() Config {
	return Config{Master: "a", Groups: map[string]map[string]string{
		"0": {"a": "a0", "b": "b0"}, "2": {"a": "a2", "b": "b2"}, "3": {"a": "a3", "b": "b3"},
	}}
}

func testCluster(t *testing.T, cfg Config) *Cluster {
	t.Helper()
	c, err := startWithLimits(t.Context(), cfg, store.Config{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func keyIn(bucket uint32) string {
	for i := 0; ; i++ {
		key := fmt.Sprintf("key/%d", i)
		if bucketID(key) == bucket {
			return key
		}
	}
}

func eventually(t *testing.T, check func() bool) {
	t.Helper()
	until := time.Now().Add(10 * time.Second)
	for !check() {
		if time.Now().After(until) {
			t.Fatal("condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func addShard(t *testing.T, c *Cluster, id string) string {
	t.Helper()
	op, err := c.AddShard(t.Context(), &spb.AddShardRequest{ShardId: id, RaftGroupIdsByRegion: c.cfg.Groups[id]})
	if err != nil || op.Status != "RUNNING" {
		t.Fatalf("add shard %s: %v, %v", id, op, err)
	}
	return op.Id
}

func progress(t *testing.T, c *Cluster, id string) *spb.Operation {
	t.Helper()
	op, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
	if err != nil || op.Status == "BLOCKED" {
		t.Fatalf("operation %v: %v", op, err)
	}
	return op
}

func waitDone(t *testing.T, c *Cluster, id string) *spb.Operation {
	t.Helper()
	var op *spb.Operation
	eventually(t, func() bool {
		op = progress(t, c, id)
		return op.Status == "DONE"
	})
	return op
}

func put(t *testing.T, g localClient, key, value string, expected *uint64) uint64 {
	t.Helper()
	out, err := g.Put(t.Context(), &pb.PutRequest{Key: key, Data: []byte(value), ExpectedRev: expected})
	if err != nil || out.Status != pb.PutStatus_PUT_STATUS_OK {
		t.Fatalf("put %v: %v", out, err)
	}
	return out.Rev
}

// Hold just the first matching IMPORT reply after the destination has applied
// it. The Raft loop and unrelated requests continue running.
type heldImport struct {
	Group
	bucket  uint32
	sealed  bool
	release chan struct{}
	once    sync.Once
}

func (g *heldImport) ApplyBucket(ctx context.Context, cmd *spb.Command) (*spb.Result, error) {
	out, err := g.Group.ApplyBucket(ctx, cmd)
	ctrl := cmd.GetControl()
	if err != nil || ctrl.GetStep() != spb.Control_IMPORT || ctrl.Transfer.Bucket != g.bucket || ctrl.Journal.Sealed != g.sealed {
		return out, err
	}
	g.once.Do(func() {
		select {
		case <-g.release:
		case <-ctx.Done():
			out, err = nil, ctx.Err()
		}
	})
	return out, err
}

type heldReplication struct {
	Group
	release chan struct{}
}

func (g heldReplication) ApplyBucket(ctx context.Context, cmd *spb.Command) (*spb.Result, error) {
	if cmd.GetReplicate() != nil {
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.Group.ApplyBucket(ctx, cmd)
}

func TestRemoveShardKeepsSecondaryOpenForPendingPut(t *testing.T) {
	ctx := t.Context()
	c, err := startWithLimits(ctx, testConfig(), store.Config{MaxBytes: 12 << 10}, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	// Both values fit separately. If B moves x first, it cannot accept y,
	// and A has no outbox slot to evict y until that Put is acknowledged.
	release := make(chan struct{})
	deliver := make(chan struct{})
	c.groups["a0"] = &heldImport{Group: c.groups["a0"], bucket: 0, release: release}
	c.groups["b0"] = heldReplication{Group: c.groups["b0"], release: deliver}
	waitDone(t, c, addShard(t, c, "2"))
	x, y := keyIn(0), keyIn(90)
	value := string(make([]byte, 8192))
	rev := put(t, c.client("a"), x, value, nil)
	eventually(t, func() bool {
		got, err := c.client("b").Get(ctx, &pb.GetRequest{Key: x})
		return err == nil && got.Rev == rev && got.ServedBy.Instance == "b2"
	})
	op, err := c.RemoveShard(ctx, &spb.RemoveShardRequest{ShardId: "2"})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		p := progress(t, c, op.Id).Regions["b"]
		if p.Completed > 0 {
			t.Fatal("secondary switched before the master")
		}
		return p.Phase == "WAITING_MASTER"
	})
	put(t, c.client("a"), y, value, nil)
	close(release)
	// Force the master to retry with its outbox full. The secondary must
	// still have room for y when replication resumes.
	eventually(t, func() bool {
		p := progress(t, c, op.Id).Regions
		return p["a"].Retries > 0 && p["b"].Phase == "WAITING_MASTER"
	})
	close(deliver)
	waitDone(t, c, op.Id)
	for _, region := range []string{"a", "b"} {
		g := c.client(region)
		if got, err := g.Get(ctx, &pb.GetRequest{Key: x}); err != nil || len(got.Data) != 8192 || got.ServedBy.Instance != region+"0" {
			t.Fatalf("moved value in %s: %v %v", region, got, err)
		}
		if got, err := g.Get(ctx, &pb.GetRequest{Key: y}); err != nil || got.Status != pb.GetStatus_GET_STATUS_MISS {
			t.Fatalf("eviction in %s: %v %v", region, got, err)
		}
	}
}

type heldInspect struct {
	Group
	started chan struct{}
	release chan struct{}
}

func (g heldInspect) Inspect(ctx context.Context) (*spb.Group, error) {
	close(g.started)
	select {
	case <-g.release:
		return g.Group.Inspect(ctx)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestPlanCannotPublishAfterMapChangedDuringInspect(t *testing.T) {
	c := testCluster(t, testConfig())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	hold := heldInspect{c.groups["a3"], make(chan struct{}), make(chan struct{})}
	c.groups["a3"] = hold
	result := make(chan error, 1)
	go func() {
		_, err := c.AddShard(ctx, &spb.AddShardRequest{ShardId: "3", RaftGroupIdsByRegion: c.cfg.Groups["3"]})
		result <- err
	}()
	select {
	case <-hold.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Another plan can finish while the first caller is waiting on a group.
	// Checking only c.active would then overwrite the new placement.
	waitDone(t, c, addShard(t, c, "2"))
	before := c.topology.Load()
	close(hold.release)
	if err := <-result; status.Code(err) != codes.FailedPrecondition || c.topology.Load() != before {
		t.Fatalf("stale plan after Inspect: %v", err)
	}
}

func TestPlanRequiresCompatibleStoreLimits(t *testing.T) {
	ctx := t.Context()
	c := testCluster(t, testConfig())
	// Report a smaller secondary, then simulate an incompatible leader
	// discovered after a successful add. A refusal must not reserve a plan.
	b0 := c.groups["b0"].(*localGroup).info
	b2 := c.groups["b2"].(*localGroup).info
	originalBytes := b0.Store.MaxBytes
	add := &spb.AddShardRequest{ShardId: "2", RaftGroupIdsByRegion: c.cfg.Groups["2"]}
	for _, cfg := range []*spb.StoreConfig{
		nil,
		{MaxBytes: 12 << 10, MaxVersions: b0.Store.MaxVersions, MaxValueBytes: b0.Store.MaxValueBytes},
		{MaxBytes: b0.Store.MaxBytes, MaxVersions: 1, MaxValueBytes: b0.Store.MaxValueBytes},
		{MaxBytes: b0.Store.MaxBytes, MaxVersions: b0.Store.MaxVersions, MaxValueBytes: 1024},
	} {
		b2.Store = cfg
		if _, err := c.AddShard(ctx, add); status.Code(err) != codes.FailedPrecondition || c.topology.Load().Revision != 1 {
			t.Fatalf("add with incompatible store %v: %v", cfg, err)
		}
	}
	b2.Store = proto.Clone(b0.Store).(*spb.StoreConfig)
	a2 := c.groups["a2"].(*localGroup).info
	for _, field := range []*int64{&a2.TtlMs, &a2.IdempotencyBytes} {
		*field = 100
		if _, err := c.AddShard(ctx, add); status.Code(err) != codes.FailedPrecondition || c.topology.Load().Revision != 1 {
			t.Fatalf("add with incompatible master settings %v: %v", a2, err)
		}
		*field = 0
	}
	waitDone(t, c, addShard(t, c, "2"))
	before := c.topology.Load()
	b0.Store.MaxBytes, b2.Store.MaxBytes = 12<<10, 12<<10
	remove := &spb.RemoveShardRequest{ShardId: "2"}
	if _, err := c.RemoveShard(ctx, remove); status.Code(err) != codes.FailedPrecondition || c.topology.Load() != before {
		t.Fatalf("remove with smaller secondary: %v", err)
	}
	b0.Store.MaxBytes, b2.Store.MaxBytes = originalBytes, originalBytes
	op, err := c.RemoveShard(ctx, remove)
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, c, op.Id)
}

func TestRemoveShardOnline(t *testing.T) {
	ctx := t.Context()
	cfg := testConfig()
	c := testCluster(t, cfg)
	release := make(chan struct{})
	c.groups["b0"] = &heldImport{Group: c.groups["b0"], bucket: 0, release: release}
	reject := func(id string, want codes.Code) {
		t.Helper()
		if _, err := c.RemoveShard(ctx, &spb.RemoveShardRequest{ShardId: id}); status.Code(err) != want {
			t.Fatalf("remove %q: got %v, want %v", id, err, want)
		}
	}
	reject("", codes.InvalidArgument)
	reject("0", codes.FailedPrecondition)
	reject("2", codes.NotFound)
	reject("unknown", codes.NotFound)
	initial := c.topology.Load().Current["a"].Buckets[0]
	waitDone(t, c, addShard(t, c, "2"))
	old := c.topology.Load().Current["a"].Buckets[0]
	a, b := c.client("a"), c.client("b")
	key := keyIn(0)
	first := put(t, a, key, "one", nil)
	op, err := c.RemoveShard(ctx, &spb.RemoveShardRequest{ShardId: "2"})
	if err != nil || op.Action != "REMOVE" || op.Regions["a"].Total != count/2 {
		t.Fatalf("remove: %v %v", op, err)
	}
	eventually(t, func() bool {
		p := progress(t, c, op.Id).Regions
		return p["a"].Phase == "DONE" && p["b"].Phase == "COPYING"
	})
	reject("2", codes.FailedPrecondition)
	reject("0", codes.FailedPrecondition)
	assertReserved := func() {
		t.Helper()
		if _, err := c.AddShard(ctx, &spb.AddShardRequest{ShardId: "2", RaftGroupIdsByRegion: cfg.Groups["2"]}); status.Code(err) != codes.AlreadyExists {
			t.Fatalf("shard ID reused: %v", err)
		}
	}
	assertReserved()
	second := put(t, b, key, "two", &first)
	eventually(t, func() bool {
		got, err := b.Get(ctx, &pb.GetRequest{Key: key})
		return err == nil && got.Rev == second && got.ServedBy.Instance == "b2"
	})
	close(release)
	waitDone(t, c, op.Id)
	reject("2", codes.NotFound)
	reject("0", codes.FailedPrecondition)
	assertReserved()
	top, _ := c.GetConfig(ctx, &spb.GetConfigRequest{})
	if top.LastOperationByShard["2"] != op.Id || top.Current["a"].Buckets[0].Epoch != initial.Epoch+2 {
		t.Fatal("lost removal operation or route epoch")
	}
	for _, route := range []*spb.Route{initial, old} {
		if _, err := c.groups[route.GroupId].ApplyBucket(ctx, write(route, []byte("stale"))); !errors.Is(err, stale) {
			t.Fatalf("stale route %v: %v", route, err)
		}
	}
	got, err := b.Get(ctx, &pb.GetRequest{Key: key, Rev: first})
	if err != nil || got.LatestRev != second || got.ServedBy.Instance != "b0" || string(got.Data) != "one" {
		t.Fatalf("history after removal: %v %v", got, err)
	}
}

func TestAddShardOnline(t *testing.T) {
	cfg := testConfig()
	c := testCluster(t, cfg)
	release := make(chan struct{})
	c.groups["b2"] = &heldImport{Group: c.groups["b2"], bucket: 55, release: release}
	ctx := t.Context()
	a, b := c.client("a"), c.client("b")
	key := keyIn(55)
	initial := put(t, a, key, "one", nil)
	top, _ := c.GetConfig(ctx, &spb.GetConfigRequest{})
	old := top.Current["a"].Buckets[55]
	id := addShard(t, c, "2")
	for _, tc := range []struct {
		shard string
		code  codes.Code
	}{{"2", codes.AlreadyExists}, {"3", codes.FailedPrecondition}} {
		_, err := c.AddShard(ctx, &spb.AddShardRequest{ShardId: tc.shard, RaftGroupIdsByRegion: cfg.Groups[tc.shard]})
		if status.Code(err) != tc.code {
			t.Fatalf("unexpected concurrent add result: %v", err)
		}
	}
	eventually(t, func() bool {
		p := progress(t, c, id).Regions
		return p["a"].Phase == "DONE" && p["b"].Bucket == 55 && p["b"].Phase == "COPYING"
	})
	if c.topology.Load().Current["b"].Buckets[55].ShardId != "0" {
		t.Fatal("expected a mixed map")
	}
	second := put(t, a, key, "two", &initial)
	eventually(t, func() bool {
		got, err := b.Get(ctx, &pb.GetRequest{Key: key})
		return err == nil && got.Rev == second && got.ServedBy.Instance == "b0" && string(got.Data) == "two"
	})
	close(release)
	waitDone(t, c, id)
	// A stale command submitted directly to the old owner must not apply.
	req := &spb.Command{Route: old, Request: &spb.Command_Delete{Delete: &pb.DeleteRequest{Key: key}}}
	if _, err := c.groups[old.GroupId].ApplyBucket(ctx, req); !errors.Is(err, stale) {
		t.Fatalf("stale owner: %v", err)
	}
	// The right group with an old epoch is stale too.
	req.Route = &spb.Route{ShardId: "2", GroupId: "a2", Epoch: 1}
	if _, err := c.groups["a2"].ApplyBucket(ctx, req); !errors.Is(err, stale) {
		t.Fatalf("stale epoch: %v", err)
	}
	waitDone(t, c, addShard(t, c, "3"))
	top, _ = c.GetConfig(ctx, &spb.GetConfigRequest{})
	for region, local := range top.Current {
		for i, route := range local.Buckets {
			if route.ShardId != top.Target[i] || route.GroupId != cfg.Groups[route.ShardId][region] {
				t.Fatalf("wrong route %s %d: %v", region, i, route)
			}
		}
	}
	for _, g := range []localClient{a, b} {
		got, err := g.Get(ctx, &pb.GetRequest{Key: key, Rev: initial})
		if err != nil || got.Rev != initial || got.LatestRev != second || string(got.Data) != "one" {
			t.Fatalf("history: %v %v", got, err)
		}
	}
}

func TestCutoverTimeoutResumesWriter(t *testing.T) {
	c := testCluster(t, testConfig())
	// With no release, the final acknowledgement misses the cutover deadline.
	c.groups["a2"] = &heldImport{Group: c.groups["a2"], bucket: 0, sealed: true}
	key := keyIn(0)
	ctx := t.Context()
	old := c.topology.Load().Current["a"].Buckets[0]
	id := addShard(t, c, "2")
	eventually(t, func() bool {
		_, err := c.groups["a0"].ReadBucket(ctx, &spb.Query{Route: old, Request: &spb.Query_Get{Get: &pb.GetRequest{Key: key}}})
		return errors.Is(err, switching)
	})
	var r *pb.PutResponse
	var err error
	eventually(t, func() bool {
		r, err = c.client("a").Put(ctx, &pb.PutRequest{Key: key, Data: []byte("held")})
		return !errors.Is(err, switching)
	})
	if err != nil || r.Rev != 1 || r.ServedBy.Instance != "a0" || !proto.Equal(c.topology.Load().Current["a"].Buckets[0], old) {
		t.Fatalf("write after abort: %v %v", r, err)
	}
	if waitDone(t, c, id).Regions["a"].Retries != 1 {
		t.Fatal("expected one retry")
	}
	eventually(t, func() bool {
		got, err := c.client("b").Get(ctx, &pb.GetRequest{Key: key})
		return err == nil && got.Rev == r.Rev && string(got.Data) == "held" && got.ServedBy.Instance == "b2"
	})
}

func TestCutoverMustLeaveTimeToResume(t *testing.T) {
	cfg := testConfig()
	for _, timeout := range []time.Duration{4750 * time.Millisecond, 5 * time.Second, 6 * time.Second, time.Duration(1<<63 - 1)} {
		cfg.CutoverTimeout = timeout
		if err := cfg.validate(); err == nil {
			t.Errorf("accepted cutover timeout %s without room for RESUME", timeout)
		}
	}
	cfg.CutoverTimeout = 4 * time.Second
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
}

func TestCatalogAndRequests(t *testing.T) {
	cfg := testConfig()
	cfg.Groups["2"]["a"] = "b0"
	if err := cfg.validate(); err == nil {
		t.Fatal("duplicate group accepted")
	}
	c := testCluster(t, testConfig())
	for _, groups := range []map[string]string{{"a": "a2"}, {"a": "a2", "b": "b3"}} {
		_, err := c.AddShard(t.Context(), &spb.AddShardRequest{ShardId: "2", RaftGroupIdsByRegion: groups})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatal(err)
		}
	}
	if c.topology.Load().Revision != 1 {
		t.Fatal("rejected plan published")
	}
}

type rejectFinalImport struct {
	Group
	bucket uint32
	once   error
}

func (g *rejectFinalImport) ApplyBucket(ctx context.Context, c *spb.Command) (*spb.Result, error) {
	ctrl := c.GetControl()
	if ctrl.GetStep() == spb.Control_IMPORT && ctrl.Journal.GetSealed() && ctrl.Transfer.Bucket == g.bucket && g.once != nil {
		err := g.once
		g.once = nil
		return nil, err
	}
	return g.Group.ApplyBucket(ctx, c)
}

func TestRemoveShardRetriesRaftOverload(t *testing.T) {
	c := testCluster(t, testConfig())
	busy, err := status.New(codes.ResourceExhausted, "queue full").WithDetails(&errdetails.ErrorInfo{
		Domain: "oracache.shardraft", Reason: "RAFT_BUSY",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Fail once after some buckets have already switched to the new owner.
	c.groups["a0"] = &rejectFinalImport{Group: c.groups["a0"], bucket: 3, once: busy.Err()}
	waitDone(t, c, addShard(t, c, "2"))
	op, err := c.RemoveShard(t.Context(), &spb.RemoveShardRequest{ShardId: "2"})
	if err != nil {
		t.Fatal(err)
	}
	if p := waitDone(t, c, op.Id).Regions["a"]; p.Retries == 0 || p.Completed != p.Total {
		t.Fatalf("expected a retry and full completion: %v", p)
	}
}

func TestRejectedFinalImportReopensSource(t *testing.T) {
	base := testCluster(t, testConfig())
	base.groups["a2"] = &rejectFinalImport{Group: base.groups["a2"], once: status.Error(codes.ResourceExhausted, "destination full")}
	state := &testState{revision: 1}
	c := persistentController(t, base, state)
	key := keyIn(0)
	before := put(t, c.client("a"), key, "before", nil)
	id := addShard(t, c, "2")
	eventually(t, func() bool {
		op, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
		return err == nil && op.Status == "BLOCKED" && op.Regions["a"].Reason != "" && op.Regions["b"].Reason != ""
	})
	c.Close()
	c = persistentController(t, base, state)
	op, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
	if err != nil || op.Status != "BLOCKED" || op.Regions["a"].Reason == "" || op.Regions["b"].Reason == "" {
		t.Fatalf("lost blocked plan after restart: %v, %v", op, err)
	}
	if c.topology.Load().Current["b"].Buckets[0].Epoch != 1 {
		t.Fatal("secondary switched despite blocked master")
	}
	r, err := c.client("a").Put(t.Context(), &pb.PutRequest{Key: key, Data: []byte("continued"), ExpectedRev: &before})
	if err != nil || r.GetRev() <= before || r.GetServedBy().GetInstance() != "a0" || c.topology.Load().Current["a"].Buckets[0].Epoch != 1 {
		t.Fatalf("refusal left source sealed or changed ownership: %v %v", r, err)
	}
	if _, err := c.AddShard(t.Context(), &spb.AddShardRequest{ShardId: "2", RaftGroupIdsByRegion: c.cfg.Groups["3"]}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("changed blocked plan: %v", err)
	}
	if resumed, err := c.AddShard(t.Context(), &spb.AddShardRequest{ShardId: "2"}); err != nil || resumed.GetId() != id {
		t.Fatalf("expected to resume %s without explicit groups: %v %v", id, resumed, err)
	}
	waitDone(t, c, id)
	got, err := c.client("a").Get(t.Context(), &pb.GetRequest{Key: key})
	if err != nil || got.GetRev() != r.Rev || string(got.GetData()) != "continued" {
		t.Fatalf("lost write while resuming: %v %v", got, err)
	}
}

func TestBlockedSecondaryDoesNotStrandMasterOnFullOutbox(t *testing.T) {
	ctx := t.Context()
	c, err := startWithLimits(ctx, testConfig(), store.Config{MaxBytes: 12 << 10}, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	// A2 owns bucket 0 while B0 still holds bucket 1. Each store has room
	// for one value. The next import on A2 will require an eviction.
	release := make(chan struct{})
	c.groups["a2"] = &heldImport{Group: c.groups["a2"], bucket: 1, release: release}
	c.groups["b2"] = &rejectFinalImport{Group: c.groups["b2"], once: status.Error(codes.PermissionDenied, "import refused")}
	x, y := keyIn(0), keyIn(1)
	value := string(make([]byte, 8192))
	rev := put(t, c.client("a"), y, value, nil)
	eventually(t, func() bool {
		got, err := c.client("b").Get(ctx, &pb.GetRequest{Key: y})
		return err == nil && got.Rev == rev
	})
	id := addShard(t, c, "2")
	regions := func() map[string]*spb.RegionProgress {
		op, err := c.GetOperation(ctx, &spb.GetOperationRequest{OperationId: id})
		if err != nil {
			t.Fatal(err)
		}
		return op.Regions
	}
	eventually(t, func() bool {
		p := regions()
		return p["b"].Phase == "BLOCKED" && p["a"].Completed == 1
	})
	if reason := regions()["b"].Reason; !strings.HasPrefix(reason, "IMPORT:") {
		t.Fatalf("cleanup masked the rejected import: %s", reason)
	}
	// B0 cannot ACK x until B resumes. A2 cannot evict x until that ACK.
	put(t, c.client("a"), x, value, nil)
	close(release)
	eventually(t, func() bool { return regions()["a"].Phase == "BLOCKED" })
	if op, err := c.AddShard(ctx, &spb.AddShardRequest{ShardId: "2"}); err != nil || op.Id != id {
		t.Fatalf("resume: %v %v", op, err)
	}
	waitDone(t, c, id)
	for _, region := range []string{"a", "b"} {
		eventually(t, func() bool {
			got, err := c.client(region).Get(ctx, &pb.GetRequest{Key: y})
			return err == nil && got.Rev == rev && got.GetServedBy().GetInstance() == region+"2"
		})
	}
}

type rejectFinalStep struct {
	Group
	step     spb.Control_Step
	transfer uint64
}

func (g *rejectFinalStep) ApplyBucket(ctx context.Context, cmd *spb.Command) (*spb.Result, error) {
	if c := cmd.GetControl(); c.GetStep() == g.step && c.Transfer.Bucket == 0 {
		if g.transfer == 0 {
			g.transfer = c.Transfer.Id
			return nil, status.Errorf(codes.FailedPrecondition, "%s refused", g.step)
		}
		if g.transfer != c.Transfer.Id {
			return nil, fenced
		}
	}
	return g.Group.ApplyBucket(ctx, cmd)
}

func TestResumeRemovalKeepsWritesAfterCommit(t *testing.T) {
	base := testCluster(t, testConfig())
	db := &testState{revision: 1}
	base.groups["a2"] = &rejectFinalStep{Group: base.groups["a2"], step: spb.Control_CLEANUP}
	c := persistentController(t, base, db)
	waitDone(t, c, addShard(t, c, "2"))
	key := keyIn(0)
	before := put(t, c.client("a"), key, "before", nil)
	req := &spb.RemoveShardRequest{ShardId: "2"}
	op, err := c.RemoveShard(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		got, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: op.Id})
		return err == nil && got.Regions["a"].Phase == "BLOCKED" && got.Regions["b"].Phase == "BLOCKED"
	})
	route := c.topology.Load().Current["a"].Buckets[0]
	if route.GroupId != "a0" {
		t.Fatal("forced failure did not happen after cutover")
	}
	after := put(t, c.client("a"), key, "after", &before)
	c.Close()
	c = persistentController(t, base, db)
	resumed, err := c.RemoveShard(t.Context(), req)
	if err != nil || resumed.Id != op.Id {
		t.Fatalf("resume: %v, %v", resumed, err)
	}
	waitDone(t, c, op.Id)
	if !proto.Equal(route, c.topology.Load().Current["a"].Buckets[0]) {
		t.Fatal("retry switched an already committed bucket twice")
	}
	// The long-lived senders belong to base. Simulate their first config
	// pull from the recovered coordinator after operating on a stale map.
	base.topology.Store(c.topology.Load())
	for _, region := range []string{"a", "b"} {
		eventually(t, func() bool {
			v, err := c.client(region).Get(t.Context(), &pb.GetRequest{Key: key})
			return err == nil && v.Rev == after && string(v.Data) == "after"
		})
	}
}

type unavailableInspect struct {
	Group
	offline atomic.Bool
}

func (g *unavailableInspect) Inspect(ctx context.Context) (*spb.Group, error) {
	if g.offline.Load() {
		return nil, status.Error(codes.Unavailable, "b0 unavailable")
	}
	return g.Group.Inspect(ctx)
}

func TestResumeOwnerDespiteUnrelatedOutage(t *testing.T) {
	for _, step := range []spb.Control_Step{spb.Control_ACTIVATE, spb.Control_RESUME} {
		t.Run(step.String(), func(t *testing.T) { testResumeOwner(t, step) })
	}
}

func testResumeOwner(t *testing.T, step spb.Control_Step) {
	ctx := t.Context()
	base := testCluster(t, testConfig())
	db := &testState{revision: 1}
	b0 := &unavailableInspect{Group: base.groups["b0"]}
	base.groups["b0"] = b0
	owner := "a3"
	if step == spb.Control_RESUME {
		// Fail after SEAL but before the new owner has been published.
		owner = "a2"
		base.groups["a3"] = &rejectFinalImport{Group: base.groups["a3"], once: status.Error(codes.PermissionDenied, "import refused")}
	}
	base.groups[owner] = &rejectFinalStep{Group: base.groups[owner], step: step}
	c := persistentController(t, base, db)
	waitDone(t, c, addShard(t, c, "2"))
	base.topology.Store(c.topology.Load())
	key := keyIn(0)
	before := put(t, c.client("a"), key, "before", nil)
	id := addShard(t, c, "3")
	blocked := func() bool {
		op, err := c.GetOperation(ctx, &spb.GetOperationRequest{OperationId: id})
		return err == nil && op.Status == "BLOCKED" && op.Regions["a"].Phase == "BLOCKED" && op.Regions["b"].Phase == "BLOCKED"
	}
	eventually(t, blocked)
	committed := c.topology.Load()
	if got := committed.Current["a"].Buckets[0].GroupId; got != owner {
		t.Fatalf("durable owner = %s, want %s", got, owner)
	}
	if _, err := c.client("a").Get(ctx, &pb.GetRequest{Key: key}); !errors.Is(err, switching) {
		t.Fatalf("bucket was not fenced: %v", err)
	}
	c.Close()
	b0.offline.Store(true)
	c = persistentController(t, base, db)
	req := &spb.AddShardRequest{ShardId: "3"}
	if op, err := c.AddShard(ctx, req); err != nil || op.Id != id || op.Status != "BLOCKED" {
		t.Fatalf("resume pending transfers: %v, %v", op, err)
	}
	eventually(t, blocked)
	got, err := c.client("a").Get(ctx, &pb.GetRequest{Key: key})
	if err != nil || got.Rev != before || string(got.Data) != "before" || got.GetServedBy().GetInstance() != owner {
		t.Fatalf("expected %s to serve the original value: %v, %v", owner, got, err)
	}
	after := put(t, c.client("a"), key, "after", &before)
	if _, err := c.AddShard(ctx, req); status.Code(err) != codes.Unavailable || !proto.Equal(committed, c.topology.Load()) {
		t.Fatalf("continued plan with b0 offline: %v", err)
	}
	b0.offline.Store(false)
	if op, err := c.AddShard(ctx, req); err != nil || op.Id != id {
		t.Fatalf("resume plan: %v, %v", op, err)
	}
	waitDone(t, c, id)
	if got, err := c.client("a").Get(ctx, &pb.GetRequest{Key: key}); err != nil || got.Rev != after {
		t.Fatalf("lost write during recovery: %v, %v", got, err)
	}
}

// Only the first bucket is affected. Lose the sealed IMPORT reply to trigger
// ABORT, then inject failures on both the abort and the next commit paths.
type flakyFinalization struct {
	Group
	failed map[spb.Control_Step]uint64
}

func (g *flakyFinalization) ApplyBucket(ctx context.Context, cmd *spb.Command) (*spb.Result, error) {
	c := cmd.GetControl()
	if c == nil || c.Transfer.Bucket != 0 {
		return g.Group.ApplyBucket(ctx, cmd)
	}
	if id := g.failed[c.Step]; id != 0 {
		if c.Step != spb.Control_IMPORT && id != c.Transfer.Id {
			return nil, fenced
		}
		return g.Group.ApplyBucket(ctx, cmd)
	}
	switch c.Step {
	case spb.Control_RESUME, spb.Control_ACTIVATE:
		g.failed[c.Step] = c.Transfer.Id
		if c.Step == spb.Control_RESUME {
			return nil, status.Error(codes.Unavailable, "election")
		}
		return nil, (&shardraft.NotLeaderError{}).GRPCStatus().Err()
	case spb.Control_IMPORT, spb.Control_CLEANUP, spb.Control_DISCARD:
		if c.Step != spb.Control_IMPORT || c.Journal.Sealed {
			if _, err := g.Group.ApplyBucket(ctx, cmd); err != nil {
				return nil, err
			}
			g.failed[c.Step] = c.Transfer.Id
			return nil, status.Error(codes.DeadlineExceeded, "lost reply")
		}
	}
	return g.Group.ApplyBucket(ctx, cmd)
}

func TestCutoverRetriesFinalizationWithSameDecision(t *testing.T) {
	c := testCluster(t, testConfig())
	for _, id := range []string{"a0", "a2"} {
		c.groups[id] = &flakyFinalization{Group: c.groups[id], failed: make(map[spb.Control_Step]uint64)}
	}
	key := keyIn(0)
	rev := put(t, c.client("a"), key, "value", nil)
	p := waitDone(t, c, addShard(t, c, "2")).Regions["a"]
	if p.Retries != 5 || p.Reason != "" || p.Completed != p.Total {
		t.Fatalf("unexpected progress after abort and commit retries: %v", p)
	}
	got, err := c.client("a").Get(t.Context(), &pb.GetRequest{Key: key})
	if err != nil || got.Rev != rev || got.ServedBy.Instance != "a2" {
		t.Fatalf("new owner unavailable: %v, %v", got, err)
	}
}
