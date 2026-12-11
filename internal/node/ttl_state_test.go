package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
)

func TestTTLCommandsSurviveLeaderChange(t *testing.T) {
	ctx := context.Background()
	c := newMemCluster(t)
	leader := c.leader(t)

	first, err := leader.PutWithExpiration(ctx, &spb.PutWithExpirationRequest{
		Request: &pb.PutRequest{
			Key:  "a",
			Data: []byte("old"),
		},
		ExpiresAtUnixMs: 10_000,
	})
	if err != nil || first.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatalf("first put: %v, %v", first, err)
	}

	batch, err := leader.BatchPutWithExpiration(ctx, &spb.BatchPutWithExpirationRequest{
		Request: &pb.BatchPutRequest{
			Items: []*pb.PutRequest{
				{Key: "a", Data: []byte("new")},
				{Key: "b", Data: []byte("other")},
			},
		},
		ExpiresAtUnixMs: 10_000,
	})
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
	before, err := leaderStore.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}

	read, err := leader.Get(ctx, &pb.GetRequest{
		Key: "a",
		Rev: first.Rev,
	})
	if err != nil || read.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
		string(read.GetData()) != "old" {
		t.Fatalf("read old version: %v, %v", read, err)
	}

	after, err := leaderStore.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("Get directly changed replicated metadata")
	}

	_, err = leader.TouchBatch(ctx, &spb.TouchBatchRequest{
		Touches: []*spb.KeyTouch{
			{Key: "a", ObservedRev: first.Rev},
		},
		ExpiresAtUnixMs: 30_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	want, err := leaderStore.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "TTL and LRU converge on every member", func() bool {
		return c.converged(want)
	})

	var saved struct {
		Keys []struct {
			Key       string `json:"key"`
			ExpiresAt int64  `json:"expires_at"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(want, &saved); err != nil {
		t.Fatal(err)
	}
	if len(saved.Keys) != 2 {
		t.Fatalf("checkpoint keys: %+v", saved.Keys)
	}
	if saved.Keys[0].Key != "a" || saved.Keys[0].ExpiresAt != 30_000 {
		t.Fatalf("touch did not update deadline and LRU: %+v", saved.Keys)
	}
	if saved.Keys[1].Key != "b" || saved.Keys[1].ExpiresAt != 10_000 {
		t.Fatalf("touch changed unrelated key: %+v", saved.Keys)
	}

	oldLeaderID := leader.Status().PeerID
	if err := leader.Close(); err != nil {
		t.Fatal(err)
	}
	leader = c.leader(t)
	if leader.Status().PeerID == oldLeaderID {
		t.Fatal("stopped member returned as leader")
	}

	newLeaderStore := c.stores[int(leader.Status().PeerID)-1]
	got, err := newLeaderStore.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got) {
		t.Fatal("leader change lost committed TTL or LRU")
	}

	expired, err := leader.Expire(ctx, &spb.ExpireRequest{
		CutoffUnixMs: 10_000,
		Limit:        10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(expired.ExpiredKeys) != 1 || expired.ExpiredKeys[0] != "b" {
		t.Fatalf("unexpected expired keys: %v", expired.ExpiredKeys)
	}

	read, err = leader.Get(ctx, &pb.GetRequest{Key: "a"})
	if err != nil || read.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
		string(read.GetData()) != "new" {
		t.Fatalf("extended key did not survive: %v, %v", read, err)
	}

	expired, err = leader.Expire(ctx, &spb.ExpireRequest{
		CutoffUnixMs: 30_000,
		Limit:        10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(expired.ExpiredKeys) != 1 || expired.ExpiredKeys[0] != "a" {
		t.Fatalf("unexpected expired keys: %v", expired.ExpiredKeys)
	}

	for _, rev := range []uint64{0, first.Rev, batch.Items[0].Rev} {
		read, err = leader.Get(ctx, &pb.GetRequest{Key: "a", Rev: rev})
		if err != nil || read.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
			t.Fatalf("expired key returned revision %d: %v, %v", rev, read, err)
		}
	}

	eventually(t, "expiration reaches surviving members", func() bool {
		for i, member := range c.nodes {
			if member.Status().PeerID == oldLeaderID {
				continue
			}
			if c.stores[i].Stats().Keys != 0 {
				return false
			}
		}
		return true
	})
}
