package node_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/node"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestReadBatcherUpdatesTTLAndLRU(t *testing.T) {
	const ttl = 30 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	grpcLis := storageListen(t)
	raftLis := storageListen(t)

	n, err := node.New(node.Config{
		NodeID: "node-1",
		Region: "master",
		GroupID: "ttl-worker-test",
		PeerID: 1,
		Peers: []node.Peer{{
			ID:         1,
			NodeID:     "node-1",
			ClientAddr: grpcLis.Addr().String(),
			RaftURL:    "http://" + raftLis.Addr().String() + "/raft",
		}},
		GRPCListener: grpcLis,
		RaftListener: raftLis,
		TTL:          ttl,
		TickInterval: 10 * time.Millisecond,
		ElectionTicks: 5,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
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
}
