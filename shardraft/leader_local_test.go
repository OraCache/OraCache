package shardraft_test

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLeaderLocalReadsWithoutQuorumRoundTrip(t *testing.T) {
	c := newCluster(t, shardraft.LeaderLocal)
	leader := c.leader(t, 0)
	put(t, leader, "key", "value")
	s := leader.Status()
	for _, n := range c.nodes {
		if n != leader {
			c.network.Cut(s.GroupID, s.PeerID, n.Status().PeerID, true)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	req := &pb.GetRequest{Key: "key"}
	got, err := leader.Get(ctx, req)
	if err != nil || string(got.GetData()) != "value" {
		t.Fatalf("leader-local Get: %v, %v", got, err)
	}
	batch, err := leader.BatchGet(ctx, &pb.BatchGetRequest{Items: []*pb.GetRequest{req}})
	if err != nil || len(batch.GetItems()) != 1 || string(batch.GetItems()[0].GetData()) != "value" {
		t.Fatalf("leader-local BatchGet: %v, %v", batch, err)
	}
	if _, err := leader.Put(ctx, &pb.PutRequest{Key: "key", Data: []byte("no quorum")}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("Put without quorum: %v", err)
	}
}

func TestLeaderLocalBucketReadFences(t *testing.T) {
	c := &cluster{network: shardraft.NewMemoryNetwork()}
	for id := uint64(1); id <= 3; id++ {
		cfg := testConfig(id, 3)
		cfg.ReadMode, cfg.ElectionTicks = shardraft.LeaderLocal, 40
		data, err := store.New(store.Config{})
		if err != nil {
			t.Fatal(err)
		}
		buckets := sharding.NewMachine(data, &spb.Group{GroupId: cfg.GroupID, ShardId: "0", Region: cfg.RegionID, MasterRegion: cfg.RegionID}, 0, nil)
		// Expose the bucket API without the config fingerprint so Cut uses GroupID.
		machine := struct {
			shardraft.StateMachine
			shardraft.BucketStateMachine
		}{buckets, buckets}
		n, err := shardraft.NewInstance(cfg, machine, c.network)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.network.Register(n); err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, n)
		runNode(t, n)
	}
	old := c.leader(t, 0)
	s := old.Status()
	put(t, old, "key", "value")
	req := &pb.GetRequest{Key: "key"}
	tr := &spb.Transfer{Id: 1, Bucket: partition.Of(req.Key, partition.DefaultCount),
		From: &spb.Route{GroupId: s.GroupID, ShardId: "0", Epoch: 1}, To: &spb.Route{GroupId: "destination", ShardId: "1", Epoch: 2}}
	step := func(n *shardraft.Instance, step spb.Control_Step) {
		t.Helper()
		if _, err := n.ApplyBucket(t.Context(), &spb.Command{Request: &spb.Command_Control{Control: &spb.Control{Step: step, Transfer: tr}}}); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	step(old, spb.Control_BEGIN)
	for _, n := range c.nodes {
		if n != old {
			c.network.Cut(s.GroupID, s.PeerID, n.Status().PeerID, true)
		}
	}
	routed := &spb.Query{Route: tr.From, Request: &spb.Query_Get{Get: req}}
	for _, n := range c.nodes {
		if n != old {
			var notLeader *shardraft.NotLeaderError
			if _, err := n.ReadBucket(t.Context(), routed); !errors.As(err, &notLeader) {
				t.Fatalf("follower GET: %v", err)
			}
		}
	}
	for _, route := range []*spb.Route{
		{GroupId: "other", ShardId: "0", Epoch: 1},
		{GroupId: s.GroupID, ShardId: "1", Epoch: 1},
		{GroupId: s.GroupID, ShardId: "0", Epoch: 2},
	} {
		if _, err := old.ReadBucket(t.Context(), &spb.Query{Route: route, Request: routed.Request}); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "STALE_ROUTE" {
			t.Fatalf("wrong route %v: %v", route, err)
		}
	}
	export := &spb.Query{Request: &spb.Query_Export{Export: tr}}
	for _, read := range []struct {
		name string
		call func(context.Context) error
	}{
		{"Get", func(ctx context.Context) error { _, err := old.Get(ctx, req); return err }},
		{"BatchGet", func(ctx context.Context) error {
			_, err := old.BatchGet(ctx, &pb.BatchGetRequest{Items: []*pb.GetRequest{req}})
			return err
		}},
		{"pending outbox", func(ctx context.Context) error {
			_, err := old.ReadBucket(ctx, &spb.Query{Request: &spb.Query_Pending{Pending: &spb.Pending{Region: "other"}}})
			return err
		}},
		{"export", func(ctx context.Context) error { _, err := old.ReadBucket(ctx, export); return err }},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		err := read.call(ctx)
		cancel()
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("isolated leader %s: %v, want ReadIndex timeout", read.name, err)
		}
	}
	leader := c.leader(t, s.PeerID)
	step(leader, spb.Control_SEAL)
	if _, err := leader.ReadBucket(t.Context(), routed); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "BUCKET_SWITCHING" {
		t.Fatalf("read of sealed bucket after failover: %v", err)
	}
}
