package node

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
)

func TestManifestSeedChecksIncomingReplicationSourceGroup(t *testing.T) {
	for _, tc := range []struct {
		name            string
		otherGeneration bool
		otherPartition  bool
	}{
		{name: "different generation", otherGeneration: true},
		{name: "different Partition", otherPartition: true},
		{name: "same generation and Partition"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "bundle")
			const dump = "{\"key\":\"seed\",\"data\":\"eA==\"}\n"
			manifest, _, err := warmup.BuildBundle(t.Context(), strings.NewReader(dump), dir, 2, store.Config{})
			if err != nil {
				t.Fatal(err)
			}
			const part = 0
			generation, sourcePartition := manifest.Generation, uint32(part)
			if tc.otherGeneration {
				generation = strings.Repeat("0", 64)
			}
			if tc.otherPartition {
				sourcePartition++
			}
			peer := Peer{ID: 1, NodeID: "seed", ClientAddr: "127.0.0.1:28091", RaftURL: "http://127.0.0.1:28191/raft"}
			cfg := Config{
				Region: "b", ShardID: part, GroupID: warmup.GroupID(manifest.Generation, "b", part),
				PeerID: peer.ID, NodeID: peer.NodeID, Peers: []Peer{peer}, GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0",
				BootstrapManifest: filepath.Join(dir, warmup.ManifestFilename), BootstrapGeneration: manifest.Generation,
				Replication: replication.Config{SourceRegion: "a", SourceGroupID: warmup.GroupID(generation, "a", sourcePartition)},
			}
			n, err := New(cfg)
			if n != nil {
				t.Cleanup(n.Close)
			}
			if wantErr := tc.otherGeneration || tc.otherPartition; (err != nil) != wantErr {
				t.Fatalf("New returned %v, want replication source error=%v", err, wantErr)
			}
		})
	}
}

func TestWarmupReplicationReadinessRequiresStreamsForCachedRegionRoles(t *testing.T) {
	const generation = "generation"
	const p = 1
	topology := cpconfigtest.Config(1)
	for i, assignment := range topology.Partitions {
		topology.Partitions[i].GroupID = warmup.GroupID(generation, assignment.Region, assignment.PartitionID)
	}
	source := replication.Config{SourceRegion: "eu", SourceGroupID: warmup.GroupID(generation, "eu", p)}
	target := replication.Config{TargetRegions: []string{"us"}}
	for _, tc := range []struct {
		name, region string
		replication  replication.Config
		ready        bool
	}{
		{name: "outgoing on master", region: "eu", replication: target, ready: true},
		{name: "incoming on slave", region: "us", replication: source, ready: true},
		{name: "missing outgoing", region: "eu"},
		{name: "missing incoming", region: "us"},
		{name: "wrong target region", region: "eu", replication: replication.Config{TargetRegions: []string{"other"}}},
		{name: "wrong source region", region: "us", replication: replication.Config{SourceRegion: "other", SourceGroupID: warmup.GroupID(generation, "other", p)}},
		{name: "outgoing on slave", region: "us", replication: replication.Config{TargetRegions: []string{"eu"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := &Node{cfg: Config{Join: true, Region: tc.region, ShardID: p, GroupID: warmup.GroupID(generation, tc.region, p), Replication: tc.replication}}
			if ready := n.warmupReplicationReady(topology); ready != tc.ready {
				t.Fatalf("replication readiness=%v, want %v", ready, tc.ready)
			}
		})
	}
}

func TestWarmupReplicationReadinessForMultipleTargets(t *testing.T) {
	const generation = "generation"
	topology := cpconfigtest.ConfigWithCount(1, 1)
	for _, id := range []string{"ap", "af"} {
		topology.Regions = append(topology.Regions, cpconfig.Region{ID: id, Role: cpconfig.RegionRoleSlave})
		topology.Partitions = append(topology.Partitions, cpconfig.PartitionAssignment{Region: id})
	}
	for i := range topology.Partitions {
		p := &topology.Partitions[i]
		p.GroupID = warmup.GroupID(generation, p.Region, p.PartitionID)
	}
	master := &Node{cfg: Config{Region: "eu", GroupID: warmup.GroupID(generation, "eu", 0)}}
	for _, targets := range [][]string{{"us", "ap"}, {"us", "ap", "other"}} {
		master.cfg.Replication.TargetRegions = targets
		if master.warmupReplicationReady(topology) {
			t.Fatalf("master with targets %v reported ready", targets)
		}
	}
	master.cfg.Replication.TargetRegions = []string{"ap", "us", "af"}
	if !master.warmupReplicationReady(topology) {
		t.Fatal("master with a target for every slave did not report ready")
	}
	for _, region := range []string{"us", "ap", "af"} {
		member := &Node{cfg: Config{
			Region: region, GroupID: warmup.GroupID(generation, region, 0),
			Replication: replication.Config{SourceRegion: "eu", SourceGroupID: master.cfg.GroupID},
		}}
		if !member.warmupReplicationReady(topology) {
			t.Fatalf("slave %q with the correct source did not report ready", region)
		}
	}
}
