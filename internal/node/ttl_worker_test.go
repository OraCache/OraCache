package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestReadBatcherUpdatesTTLAndLRU(t *testing.T) {
	const ttl = 2 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	grpcLis := storageListen(t)
	raftLis := storageListen(t)

	n, err := node.New(node.Config{
		NodeID:  "node-1",
		Region:  "master",
		GroupID: "ttl-worker-test",
		PeerID:  1,
		Peers: []node.Peer{{
			ID:         1,
			NodeID:     "node-1",
			ClientAddr: grpcLis.Addr().String(),
			RaftURL:    "http://" + raftLis.Addr().String() + "/raft",
		}},
		GRPCListener:  grpcLis,
		RaftListener:  raftLis,
		TTL:           ttl,
		TickInterval:  10 * time.Millisecond,
		ElectionTicks: 5,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()

	t.Cleanup(func() {
		cancel()
		n.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	eventually(t, "ready leader", func() bool {
		st := n.Status()
		return st.Running && st.Ready && st.Role == "StateLeader"
	})

	conn, err := grpc.NewClient(
		n.GRPCAddr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewCacheGatewayClient(conn)

	put := func(key, value string) uint64 {
		t.Helper()
		res, err := client.Put(ctx, &pb.PutRequest{
			Key: key, Data: []byte(value),
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %q: %v, %v", key, res, err)
		}
		return res.Rev
	}

	type checkpointView struct {
		Keys []struct {
			Key       string `json:"key"`
			ExpiresAt int64  `json:"expires_at"`
			Versions  []struct {
				Rev uint64 `json:"rev"`
			} `json:"versions"`
		} `json:"keys"`
	}

	readCheckpoint := func() checkpointView {
		t.Helper()
		data, err := n.Store().Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		var view checkpointView
		if err := json.Unmarshal(data, &view); err != nil {
			t.Fatal(err)
		}
		return view
	}

	oldRev := put("a", "old")
	put("a", "new")
	put("b", "other")

	before := readCheckpoint()
	if len(before.Keys) != 2 || before.Keys[0].Key != "b" ||
		before.Keys[1].Key != "a" {
		t.Fatalf("unexpected initial LRU: %+v", before.Keys)
	}

	oldDeadline := before.Keys[1].ExpiresAt
	otherDeadline := before.Keys[0].ExpiresAt

	// Ensure a later touch can observably extend the deadline.
	eventually(t, "time advanced beyond the last write", func() bool {
		return time.Now().Add(ttl).UnixMilli() > oldDeadline
	})

	res, err := client.Get(ctx, &pb.GetRequest{Key: "a", Rev: oldRev})
	if err != nil || res.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
		string(res.GetData()) != "old" {
		t.Fatalf("get old version: %v, %v", res, err)
	}

	eventually(t, "worker committed TTL and LRU updates", func() bool {
		view := readCheckpoint()
		return len(view.Keys) == 2 &&
			view.Keys[0].Key == "a" &&
			view.Keys[0].ExpiresAt > oldDeadline &&
			len(view.Keys[0].Versions) == 2 &&
			view.Keys[1].Key == "b" &&
			view.Keys[1].ExpiresAt == otherDeadline
	})

	keepAliveUntil := time.Now().Add(2 * ttl)
	for time.Now().Before(keepAliveUntil) {
		res, err := client.Get(ctx, &pb.GetRequest{
			Key: "a",
			Rev: oldRev,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
			string(res.GetData()) != "old" {
			t.Fatalf("actively read key expired: %v", res)
		}

		time.Sleep(50 * time.Millisecond)
	}

	eventually(t, "only the actively read key survives", func() bool {
		// The checkpoint retains the version watermark for expired b.
		return n.Store().Stats().Keys == 1 && n.Store().Peek("b", 0).Status == store.GetMiss &&
			n.Store().Peek("a", oldRev).Status == store.GetHit && string(n.Store().Peek("a", 0).Version.Data) == "new"
	})

	eventually(t, "key expires after reads stop", func() bool {
		return n.Store().Stats().Keys == 0
	})
}

func TestExpirerAutomaticallyRemovesAllVersions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)

	grpcLis := storageListen(t)
	raftLis := storageListen(t)

	n, err := node.New(node.Config{
		NodeID:  "node-1",
		Region:  "master",
		GroupID: "ttl-expirer-test",
		PeerID:  1,
		Peers: []node.Peer{{
			ID:         1,
			NodeID:     "node-1",
			ClientAddr: grpcLis.Addr().String(),
			RaftURL:    "http://" + raftLis.Addr().String() + "/raft",
		}},
		GRPCListener:  grpcLis,
		RaftListener:  raftLis,
		TTL:           500 * time.Millisecond,
		TickInterval:  10 * time.Millisecond,
		ElectionTicks: 5,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()

	t.Cleanup(func() {
		cancel()
		n.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	eventually(t, "ready leader", func() bool {
		st := n.Status()
		return st.Running && st.Ready && st.Role == "StateLeader"
	})

	conn, err := grpc.NewClient(
		n.GRPCAddr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewCacheGatewayClient(conn)

	put, err := client.BatchPut(ctx, &pb.BatchPutRequest{
		Items: []*pb.PutRequest{
			{Key: "a", Data: []byte("old")},
			{Key: "a", Data: []byte("new")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(put.Items) != 2 {
		t.Fatalf("unexpected batch response: %v", put)
	}
	for _, item := range put.Items {
		if item.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put failed: %v", item)
		}
	}

	eventually(t, "key automatically expired", func() bool {
		return n.Store().Stats().Keys == 0
	})

	for _, rev := range []uint64{0, put.Items[0].Rev, put.Items[1].Rev} {
		got, err := client.Get(ctx, &pb.GetRequest{Key: "a", Rev: rev})
		if err != nil {
			t.Fatal(err)
		}
		if got.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
			t.Fatalf("revision %d survived expiration: %v", rev, got)
		}
	}
}

func TestReadBatcherChangesLRUEvictionVictim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)

	grpcLis := storageListen(t)
	raftLis := storageListen(t)

	perKeyBytes := store.SingleVersionBytes("a", make([]byte, 100))

	n, err := node.New(node.Config{
		NodeID:  "node-1",
		Region:  "master",
		GroupID: "lru-eviction-test",
		PeerID:  1,
		Peers: []node.Peer{{
			ID:         1,
			NodeID:     "node-1",
			ClientAddr: grpcLis.Addr().String(),
			RaftURL:    "http://" + raftLis.Addr().String() + "/raft",
		}},
		GRPCListener: grpcLis,
		RaftListener: raftLis,
		Store: store.Config{
			MaxVersions:   2,
			MaxValueBytes: 100,
			MaxBytes:      2 * perKeyBytes,
		},
		TTL:           time.Minute,
		TickInterval:  10 * time.Millisecond,
		ElectionTicks: 5,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()

	t.Cleanup(func() {
		cancel()
		n.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	eventually(t, "ready leader", func() bool {
		st := n.Status()
		return st.Running && st.Ready && st.Role == "StateLeader"
	})

	conn, err := grpc.NewClient(
		n.GRPCAddr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewCacheGatewayClient(conn)

	payload := bytes.Repeat([]byte("x"), 100)

	put := func(key string) uint64 {
		t.Helper()
		res, err := client.Put(ctx, &pb.PutRequest{
			Key: key, Data: payload,
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %q: %v, %v", key, res, err)
		}
		return res.Rev
	}

	aRev := put("a")
	put("b")

	got, err := client.Get(ctx, &pb.GetRequest{Key: "a"})
	if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
		got.GetRev() != aRev {
		t.Fatalf("read a: %v, %v", got, err)
	}

	eventually(t, "read promotes a ahead of b", func() bool {
		data, err := n.Store().Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		var view struct {
			Keys []struct {
				Key string `json:"key"`
			} `json:"keys"`
		}
		if err := json.Unmarshal(data, &view); err != nil {
			t.Fatal(err)
		}
		return len(view.Keys) == 2 &&
			view.Keys[0].Key == "a" &&
			view.Keys[1].Key == "b"
	})

	cRev := put("c")

	got, err = client.Get(ctx, &pb.GetRequest{Key: "b"})
	if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
		t.Fatalf("b must be evicted: %v, %v", got, err)
	}

	for key, rev := range map[string]uint64{"a": aRev, "c": cRev} {
		got, err := client.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil {
			t.Fatal(err)
		}
		if got.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
			got.GetRev() != rev || !bytes.Equal(got.GetData(), payload) {
			t.Fatalf("%s must survive unchanged: %v", key, got)
		}
	}

	stats := n.Store().Stats()
	if stats.Keys != 2 || stats.Bytes > 2*perKeyBytes {
		t.Fatalf("unexpected store usage: %+v", stats)
	}
}
