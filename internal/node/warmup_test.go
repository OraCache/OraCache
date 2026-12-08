package node_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestFreshSnapshotSeedTransfersDataToAnEmptyLearner(t *testing.T) {
	checkpoint, _, err := warmup.Snapshot(t.Context(), strings.NewReader("{\"key\":\"seeded\",\"data\":\"eA==\"}\n"), store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := node.Config{Region: "a", GroupID: "fresh/0/1", BootstrapSnapshot: filepath.Join(t.TempDir(), "seed.snapshot"),
		BootstrapSnapshotSHA256: fmt.Sprintf("%x", sha256.Sum256(checkpoint)),
		TickInterval:            15 * time.Millisecond, ElectionTicks: 10, SnapshotEntries: 10000}
	if err := os.WriteFile(cfg.BootstrapSnapshot, checkpoint, 0600); err != nil {
		t.Fatal(err)
	}
	seedGRPC, seedRaft := storageListen(t), storageListen(t)
	seed := node.Peer{ID: 1, NodeID: "seed", ClientAddr: seedGRPC.Addr().String(), RaftURL: "http://" + seedRaft.Addr().String() + "/raft"}
	cfg.NodeID, cfg.PeerID, cfg.Peers = seed.NodeID, seed.ID, []node.Peer{seed}
	cfg.GRPCListener, cfg.RaftListener = seedGRPC, seedRaft
	bad := cfg
	bad.BootstrapSnapshotSHA256 = strings.Repeat("0", 64)
	if _, err := node.New(bad); err == nil {
		t.Fatal("seed accepted a mismatching checksum")
	}
	source, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	start := func(member *node.Node) {
		t.Helper()
		runCtx, stop := context.WithCancel(ctx)
		finished := make(chan error, 1)
		go func() { finished <- member.Run(runCtx) }()
		t.Cleanup(func() {
			stop()
			if err := <-finished; err != nil {
				t.Error(err)
			}
		})
	}
	start(source)
	eventuallyReplication(t, ctx, func() bool {
		status := source.Status()
		return status.Ready && status.Role == "StateLeader" && status.SnapshotIndex > 0
	})
	learnerGRPC, learnerRaft := storageListen(t), storageListen(t)
	peer := node.Peer{ID: 2, NodeID: "learner", ClientAddr: learnerGRPC.Addr().String(), RaftURL: "http://" + learnerRaft.Addr().String() + "/raft"}
	join := cfg
	join.NodeID, join.PeerID, join.Peers, join.Join = peer.NodeID, peer.ID, []node.Peer{seed, peer}, true
	join.GRPCListener, join.RaftListener = learnerGRPC, learnerRaft
	if _, err := node.New(join); err == nil {
		t.Fatal("joining member accepted a bootstrap snapshot")
	}
	join.BootstrapSnapshot, join.BootstrapSnapshotSHA256 = "", ""
	target, err := node.New(join)
	if err != nil {
		t.Fatal(err)
	}
	start(target)
	if _, err := source.AddLearner(ctx, "join-seed", shardraft.Peer{ID: peer.ID, NodeID: peer.NodeID, Address: peer.ClientAddr, RaftAddress: peer.RaftURL}); err != nil {
		t.Fatal(err)
	}
	eventuallyReplication(t, ctx, func() bool {
		got := target.Store().Peek("seeded", 0)
		return target.Status().SnapshotIndex > 0 && got.Status == store.GetHit &&
			got.Version.Rev == 1 && string(got.Version.Data) == "x"
	})
	conn, err := grpc.NewClient(seed.ClientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewCacheGatewayClient(conn)
	result, err := client.Put(ctx, &pb.PutRequest{Key: "seeded", Data: []byte("next")})
	if err != nil || result.GetRev() <= 1 {
		t.Fatalf("new write after restore: %v, %v", result, err)
	}
}
