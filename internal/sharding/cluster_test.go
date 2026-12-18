package sharding

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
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

func TestPlanPreservesMaximumOwners(t *testing.T) {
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
		again, _ := plan(current, added)
		if !slices.Equal(again, next) {
			t.Fatal("unstable plan")
		}
		sizes := map[string]int{}
		for i, owner := range next {
			if owner != added && owner != current[i] {
				t.Fatal("moved between existing shards")
			}
			sizes[owner]++
		}
		if len(sizes) != n || sizes[added] != int(count)/n {
			t.Fatalf("unexpected sizes %v", sizes)
		}
		for _, size := range sizes {
			if size < int(count)/n || size > (int(count)+n-1)/n {
				t.Fatalf("unbalanced %v", sizes)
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

func TestPlanRemovalOnlyMovesDepartingBuckets(t *testing.T) {
	current := make([]string, count)
	for i := range current {
		current[i] = "1"
	}
	for n := 2; n <= int(count); n++ {
		var err error
		current, err = plan(current, fmt.Sprint(n))
		if err != nil {
			t.Fatal(err)
		}
		next, err := planRemoval(current, "1")
		if err != nil {
			t.Fatal(err)
		}
		again, _ := planRemoval(current, "1")
		if !slices.Equal(again, next) {
			t.Fatal("unstable removal plan")
		}
		sizes := map[string]int{}
		for i, owner := range next {
			if owner == "1" || current[i] != "1" && current[i] != owner {
				t.Fatalf("bucket %d moved from %s to %s", i, current[i], owner)
			}
			sizes[owner]++
		}
		for _, size := range sizes {
			if size < int(count)/(n-1) || size > (int(count)+n-2)/(n-1) {
				t.Fatalf("unbalanced %v", sizes)
			}
		}
	}
}

func testCluster(t *testing.T, cfg Config) *Cluster {
	t.Helper()
	c, err := startLocal(t.Context(), cfg)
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
	add := addShard(t, c, "2")
	eventually(t, func() bool { return progress(t, c, add).Status == "DONE" })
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
	eventually(t, func() bool { return progress(t, c, op.Id).Status == "DONE" })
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
	id := addShard(t, c, "2")
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
	before := c.topology.Load()
	close(hold.release)
	if err := <-result; status.Code(err) != codes.FailedPrecondition || c.topology.Load() != before {
		t.Fatalf("stale plan after Inspect: %v", err)
	}
}

func TestPlanRequiresCompatibleStoreLimits(t *testing.T) {
	ctx := t.Context()
	c, err := startWithLimits(ctx, testConfig(), store.Config{MaxBytes: 24 << 10}, 10000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	// Report a smaller secondary, then simulate an incompatible leader
	// discovered after a successful add. A refusal must not reserve a plan.
	b0 := c.groups["b0"].(*localGroup).info
	b2 := c.groups["b2"].(*localGroup).info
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
	id := addShard(t, c, "2")
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
	before := c.topology.Load()
	b0.Store.MaxBytes, b2.Store.MaxBytes = 12<<10, 12<<10
	remove := &spb.RemoveShardRequest{ShardId: "2"}
	if _, err := c.RemoveShard(ctx, remove); status.Code(err) != codes.FailedPrecondition || c.topology.Load() != before {
		t.Fatalf("remove with smaller secondary: %v", err)
	}
	b0.Store.MaxBytes, b2.Store.MaxBytes = 24<<10, 24<<10
	op, err := c.RemoveShard(ctx, remove)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return progress(t, c, op.Id).Status == "DONE" })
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
	id := addShard(t, c, "2")
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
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
	eventually(t, func() bool { return progress(t, c, op.Id).Status == "DONE" })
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
	key, other := keyIn(55), keyIn(90)
	initial := put(t, a, key, "one", nil)
	put(t, b, other, "delete me", nil)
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
	out, err := a.Delete(ctx, &pb.DeleteRequest{Key: other})
	if err != nil || out.Status != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete: %v %v", out, err)
	}
	eventually(t, func() bool {
		got, err := b.Get(ctx, &pb.GetRequest{Key: key})
		return err == nil && got.Rev == second && got.ServedBy.Instance == "b0" && string(got.Data) == "two"
	})
	close(release)
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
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
	id = addShard(t, c, "3")
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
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
		got, err = g.Get(ctx, &pb.GetRequest{Key: other})
		if err != nil || got.Status != pb.GetStatus_GET_STATUS_MISS {
			t.Fatalf("delete lost: %v %v", got, err)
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
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
	if progress(t, c, id).Regions["a"].Retries != 1 {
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
	if _, err := startLocal(t.Context(), cfg); err == nil {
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
	id := addShard(t, c, "2")
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
	op, err := c.RemoveShard(t.Context(), &spb.RemoveShardRequest{ShardId: "2"})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return progress(t, c, op.Id).Status == "DONE" })
	if p := progress(t, c, op.Id).Regions["a"]; p.Retries == 0 || p.Completed != p.Total {
		t.Fatalf("expected a retry and full completion: %v", p)
	}
}

func TestRejectedFinalImportReopensSource(t *testing.T) {
	c := testCluster(t, testConfig())
	c.groups["a2"] = &rejectFinalImport{Group: c.groups["a2"], once: status.Error(codes.ResourceExhausted, "destination full")}
	key := keyIn(0)
	before := put(t, c.client("a"), key, "before", nil)
	id := addShard(t, c, "2")
	eventually(t, func() bool {
		op, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
		return err == nil && op.Status == "BLOCKED" && op.Regions["a"].Reason != "" && op.Regions["b"].Reason != ""
	})
	if c.topology.Load().Current["b"].Buckets[0].Epoch != 1 {
		t.Fatal("secondary switched despite blocked master")
	}
	r, err := c.client("a").Put(t.Context(), &pb.PutRequest{Key: key, Data: []byte("continued"), ExpectedRev: &before})
	if err != nil || r.GetRev() <= before || r.GetServedBy().GetInstance() != "a0" || c.topology.Load().Current["a"].Buckets[0].Epoch != 1 {
		t.Fatalf("refusal left source sealed or changed ownership: %v %v", r, err)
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
	id := addShard(t, c, "2")
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
	p := progress(t, c, id).Regions["a"]
	if p.Retries != 5 || p.Reason != "" || p.Completed != p.Total {
		t.Fatalf("unexpected progress after abort and commit retries: %v", p)
	}
	got, err := c.client("a").Get(t.Context(), &pb.GetRequest{Key: key})
	if err != nil || got.Rev != rev || got.ServedBy.Instance != "a2" {
		t.Fatalf("new owner unavailable: %v, %v", got, err)
	}
}
