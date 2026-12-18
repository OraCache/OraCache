package node

import (
	"fmt"
	"slices"
	"strings"

	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/warmup"
)

func validateWarmupReplicationSource(cfg Config) error {
	if cfg.BootstrapManifest == "" || cfg.Replication.SourceRegion == "" {
		return nil
	}
	want := warmup.GroupID(cfg.BootstrapGeneration, cfg.Replication.SourceRegion, cfg.ShardID)
	if cfg.Replication.SourceGroupID != want {
		return fmt.Errorf("node: replication source group must match the warmup generation and Partition: want %q", want)
	}
	return nil
}

// warmupReplicationReady checks cached desired topology for all voters of a
// warmup group, including those that received the snapshot through Raft.
func (n *Node) warmupReplicationReady(config *cpconfig.Config) bool {
	cfg := n.cfg
	groupPath, warmupGroup := strings.CutPrefix(cfg.GroupID, warmup.GroupIDPrefix)
	if !warmupGroup {
		return true
	}
	generation, _, ok := strings.Cut(groupPath, "/")
	assignment, placed := config.Assignment(cfg.Region, cfg.ShardID)
	if !ok || !placed || assignment.GroupID != cfg.GroupID {
		return false
	}
	rc := cfg.Replication
	master := config.MasterRegion()
	if cfg.Region != master {
		return rc.SourceRegion == master && rc.SourceGroupID == warmup.GroupID(generation, master, cfg.ShardID) &&
			len(rc.TargetRegions) == 0
	}
	if rc.SourceRegion != "" || len(rc.TargetRegions) != len(config.Regions)-1 {
		return false
	}
	for _, region := range config.Regions {
		if region.ID != master && !slices.Contains(rc.TargetRegions, region.ID) {
			return false
		}
	}
	return true
}
