package node_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestBundleSeedRejectsWrongPartitionEvenWithMatchingSHA256(t *testing.T) {
	keys := [2]string{}
	for i := 0; keys[0] == "" || keys[1] == ""; i++ {
		key := fmt.Sprintf("seed-%d", i)
		keys[partition.Of(key, 2)] = key
	}
	dump := fmt.Sprintf("{\"key\":%q,\"data\":\"eA==\"}\n{\"key\":%q,\"data\":\"eQ==\"}\n", keys[0], keys[1])
	dir := filepath.Join(t.TempDir(), "bundle")
	manifest, _, err := warmup.BuildBundle(t.Context(), strings.NewReader(dump), dir, 2, store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	wrong := manifest.Partitions[0]
	data, err := os.ReadFile(filepath.Join(dir, wrong.File))
	if err != nil {
		t.Fatal(err)
	}
	entry := &manifest.Partitions[1]
	entry.Size, entry.SHA256 = wrong.Size, wrong.SHA256
	if err := os.WriteFile(filepath.Join(dir, entry.File), data, 0600); err != nil {
		t.Fatal(err)
	}
	manifest.Generation = ""
	canonical, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	manifest.Generation = fmt.Sprintf("%x", sha256.Sum256(canonical))
	metadata, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, warmup.ManifestFilename)
	if err := os.WriteFile(path, metadata, 0600); err != nil {
		t.Fatal(err)
	}
	grpcLis, raftLis := storageListen(t), storageListen(t)
	peer := node.Peer{ID: 1, NodeID: "seed", ClientAddr: grpcLis.Addr().String(), RaftURL: "http://" + raftLis.Addr().String() + "/raft"}
	cfg := node.Config{
		Region: "a", ShardID: 1, GroupID: warmup.GroupID(manifest.Generation, "a", 1),
		NodeID: peer.NodeID, PeerID: peer.ID, Peers: []node.Peer{peer}, GRPCListener: grpcLis, RaftListener: raftLis,
		BootstrapManifest: path, BootstrapGeneration: manifest.Generation,
	}
	if _, err := node.New(cfg); err == nil {
		t.Fatalf("bootstrap must reject a checkpoint with keys in the wrong partition, got %v", err)
	}
}

func TestBundleSeedCanOnlyStartOnceOnItsVolume(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bundle")
	manifest, _, err := warmup.BuildBundle(t.Context(), strings.NewReader("{\"key\":\"seed\",\"data\":\"eA==\"}\n"), dir, 1, store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	peer := node.Peer{ID: 1, NodeID: "seed", ClientAddr: "127.0.0.1:28091", RaftURL: "http://127.0.0.1:28191/raft"}
	cfg := node.Config{
		Region: "a", GroupID: warmup.GroupID(manifest.Generation, "a", 0), NodeID: peer.NodeID, PeerID: 1, Peers: []node.Peer{peer},
		GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0", BootstrapManifest: filepath.Join(dir, warmup.ManifestFilename), BootstrapGeneration: manifest.Generation,
	}
	first, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	first.Close()
	if second, err := node.New(cfg); err == nil {
		second.Close()
		t.Fatal("an already claimed group accepted the initial snapshot a second time")
	}
	cfg.BootstrapManifest, cfg.BootstrapGeneration = "", ""
	if second, err := node.New(cfg); err == nil {
		second.Close()
		t.Fatal("a group ID reserved for a manifest accepted a fresh empty Store")
	}
}

func TestStandaloneSeedCanOnlyStartOnceOnItsVolume(t *testing.T) {
	checkpoint, _, err := warmup.Snapshot(t.Context(), strings.NewReader("{\"key\":\"seed\",\"data\":\"eA==\"}\n"), store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "seed.snapshot")
	if err := os.WriteFile(path, checkpoint, 0600); err != nil {
		t.Fatal(err)
	}
	peer := node.Peer{ID: 1, NodeID: "seed", ClientAddr: "127.0.0.1:28091", RaftURL: "http://127.0.0.1:28191/raft"}
	cfg := node.Config{
		Region: "a", GroupID: "fresh/0/standalone", NodeID: peer.NodeID, PeerID: peer.ID, Peers: []node.Peer{peer},
		GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0", BootstrapSnapshot: path, BootstrapSnapshotSHA256: fmt.Sprintf("%x", sha256.Sum256(checkpoint)),
	}
	first, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	first.Close()
	if second, err := node.New(cfg); err == nil {
		second.Close()
		t.Fatal("an already claimed group accepted the standalone snapshot a second time")
	} else if !errors.Is(err, os.ErrExist) {
		t.Fatalf("restart error = %v, want the existing bootstrap marker", err)
	}
}

func TestFreshSnapshotSeedTransfersDataToAnEmptyLearner(t *testing.T) {
	checkpoint, _, err := warmup.Snapshot(t.Context(), strings.NewReader("{\"key\":\"seeded\",\"data\":\"eA==\"}\n"), store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := node.Config{Region: "a", GroupID: "fresh/0/1", BootstrapSnapshot: filepath.Join(t.TempDir(), "seed.snapshot"),
		BootstrapSnapshotSHA256: fmt.Sprintf("%x", sha256.Sum256(checkpoint)),
		TickInterval:            15 * time.Millisecond, ElectionTicks: 10, SnapshotEntries: 10000, TTL: time.Minute}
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
	startedAt := time.Now()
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
	deadline := func(member *node.Node) int64 {
		t.Helper()
		data, err := member.Store().Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		var snapshot struct {
			Keys []struct {
				ExpiresAt int64 `json:"expires_at"`
			} `json:"keys"`
		}
		if err := json.Unmarshal(data, &snapshot); err != nil || len(snapshot.Keys) != 1 {
			t.Fatalf("seed checkpoint expiration: %s, %v", data, err)
		}
		return snapshot.Keys[0].ExpiresAt
	}
	seedDeadline := deadline(source)
	if seedDeadline < startedAt.Add(cfg.TTL).UnixMilli() || seedDeadline > time.Now().Add(cfg.TTL).UnixMilli() {
		t.Fatalf("invalid seed deadline: %v", time.UnixMilli(seedDeadline))
	}
	if got := deadline(target); got != seedDeadline {
		t.Fatalf("learner deadline = %d, want the seed deadline %d", got, seedDeadline)
	}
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
