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
	"github.com/OraCache/oracache/shardraft"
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
	return Config{Master: "a", Initial: "1", Groups: map[string]map[string]string{
		"1": {"a": "a1", "b": "b1"}, "2": {"a": "a2", "b": "b2"}, "3": {"a": "a3", "b": "b3"},
	}}
}

func testCluster(t *testing.T, cfg Config) *localCluster {
	t.Helper()
	c, err := Start(t.Context(), cfg)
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

func addShard(t *testing.T, c *localCluster, id string) string {
	t.Helper()
	op, err := c.AddShard(t.Context(), &spb.AddShardRequest{ShardId: id, RaftGroupIdsByRegion: c.cfg.Groups[id]})
	if err != nil || op.Status != "RUNNING" {
		t.Fatalf("add shard %s: %v, %v", id, op, err)
	}
	return op.Id
}

func progress(t *testing.T, c *localCluster, id string) *spb.Operation {
	t.Helper()
	op, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
	if err != nil || op.Status == "BLOCKED" {
		t.Fatalf("operation %v: %v", op, err)
	}
	return op
}

func put(t *testing.T, g *Gateway, key, value string, expected *uint64) uint64 {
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

func TestAddShardOnline(t *testing.T) {
	cfg := testConfig()
	c := testCluster(t, cfg)
	release := make(chan struct{})
	c.groups["b2"] = &heldImport{Group: c.groups["b2"], bucket: 55, release: release}
	ctx := t.Context()
	a, b := c.Gateway("a"), c.Gateway("b")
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
	if c.topology.Load().Current["b"].Buckets[55].ShardId != "1" {
		t.Fatal("expected a mixed map")
	}
	second := put(t, a, key, "two", &initial)
	out, err := a.Delete(ctx, &pb.DeleteRequest{Key: other})
	if err != nil || out.Status != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete: %v %v", out, err)
	}
	eventually(t, func() bool {
		got, err := b.Get(ctx, &pb.GetRequest{Key: key})
		return err == nil && got.Rev == second && got.ServedBy.Instance == "b1" && string(got.Data) == "two"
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
	for _, g := range []*Gateway{a, b} {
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
		_, err := c.groups["a1"].ReadBucket(ctx, &spb.Query{Route: old, Request: &spb.Query_Get{Get: &pb.GetRequest{Key: key}}})
		return errors.Is(err, switching)
	})
	short, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if _, err := c.Gateway("a").Put(short, &pb.PutRequest{Key: key, Data: []byte("expired")}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expired write: %v", err)
	}
	r, err := c.Gateway("a").Put(ctx, &pb.PutRequest{Key: key, Data: []byte("held")})
	if err != nil || r.Rev != 1 || r.ServedBy.Instance != "a1" || !proto.Equal(c.topology.Load().Current["a"].Buckets[0], old) {
		t.Fatalf("write after abort: %v %v", r, err)
	}
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
	if progress(t, c, id).Regions["a"].Retries != 1 {
		t.Fatal("expected one retry")
	}
	eventually(t, func() bool {
		got, err := c.Gateway("b").Get(ctx, &pb.GetRequest{Key: key})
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

func TestDelayedSwitchResponseDoesNotWaitForNextAttempt(t *testing.T) {
	c := testCluster(t, testConfig())
	g := c.Gateway("a")
	src := c.groups["a1"]
	_, _, tr := testMachines()
	control := func(step spb.Control_Step) {
		t.Helper()
		cmd := &spb.Control{Step: step, Transfer: tr}
		if _, err := src.ApplyBucket(t.Context(), &spb.Command{Request: &spb.Command_Control{Control: cmd}}); err != nil {
			t.Fatal(err)
		}
	}
	control(spb.Control_BEGIN)
	control(spb.Control_SEAL)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	calls := 0
	res, err := g.call(ctx, keyIn(0), "a", func(ctx context.Context, n Group, r *spb.Route) (*spb.Result, error) {
		calls++
		out, err := n.ApplyBucket(ctx, write(r, []byte("held")))
		if calls == 1 {
			if !errors.Is(err, switching) {
				t.Fatalf("expected a sealed source, got %v", err)
			}
			// Delay delivery of the rejection until the next COPY has begun.
			// The second attempt's channel stays open throughout this test.
			control(spb.Control_RESUME)
			tr.Id++
			control(spb.Control_BEGIN)
			c.mu.Lock()
			c.attempts["a"] = &attempt{region: "a", transfer: tr, serving: make(chan struct{})}
			c.mu.Unlock()
		}
		return out, err
	})
	if err != nil || calls != 2 || res.Put.Rev != 1 || res.Put.ServedBy.Instance != "a1" {
		t.Fatalf("retry on resumed source: calls=%d result=%v err=%v", calls, res, err)
	}
}

func TestCatalogAndRequests(t *testing.T) {
	cfg := testConfig()
	cfg.Groups["2"]["a"] = "b1"
	if _, err := Start(t.Context(), cfg); err == nil {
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
	g := c.Gateway("a")
	calls := 0
	_, err := g.call(t.Context(), "key", "a", func(context.Context, Group, *spb.Route) (*spb.Result, error) {
		calls++
		return nil, status.Error(codes.Unavailable, "outcome unknown")
	})
	if calls != 1 || status.Code(err) != codes.Unavailable {
		t.Fatal("retried uncertain outcome")
	}
}

type fullDestination struct{ Group }

func (g fullDestination) ApplyBucket(ctx context.Context, c *spb.Command) (*spb.Result, error) {
	if ctrl := c.GetControl(); ctrl.GetStep() == spb.Control_IMPORT && ctrl.GetJournal().GetSealed() {
		return nil, status.Error(codes.ResourceExhausted, "destination full")
	}
	return g.Group.ApplyBucket(ctx, c)
}

func TestRejectedFinalImportReopensSource(t *testing.T) {
	c := testCluster(t, testConfig())
	c.groups["a2"] = fullDestination{c.groups["a2"]}
	key := keyIn(0)
	before := put(t, c.Gateway("a"), key, "before", nil)
	id := addShard(t, c, "2")
	eventually(t, func() bool {
		op, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
		return err == nil && op.Status == "BLOCKED" && op.Regions["a"].Reason != ""
	})
	r, err := c.Gateway("a").Put(t.Context(), &pb.PutRequest{Key: key, Data: []byte("continued"), ExpectedRev: &before})
	if err != nil || r.GetRev() <= before || r.GetServedBy().GetInstance() != "a1" || c.topology.Load().Current["a"].Buckets[0].Epoch != 1 {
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
	for _, id := range []string{"a1", "a2"} {
		c.groups[id] = &flakyFinalization{Group: c.groups[id], failed: make(map[spb.Control_Step]uint64)}
	}
	key := keyIn(0)
	rev := put(t, c.Gateway("a"), key, "value", nil)
	id := addShard(t, c, "2")
	eventually(t, func() bool { return progress(t, c, id).Status == "DONE" })
	p := progress(t, c, id).Regions["a"]
	if p.Retries != 5 || p.Reason != "" || p.Completed != p.Total {
		t.Fatalf("unexpected progress after abort and commit retries: %v", p)
	}
	got, err := c.Gateway("a").Get(t.Context(), &pb.GetRequest{Key: key})
	if err != nil || got.Rev != rev || got.ServedBy.Instance != "a2" {
		t.Fatalf("new owner unavailable: %v, %v", got, err)
	}
}
