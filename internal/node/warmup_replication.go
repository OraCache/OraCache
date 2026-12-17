package node

import (
	"fmt"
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
	switch len(config.Regions) {
	case 1:
		return rc.SourceRegion == "" && len(rc.TargetRegions) == 0
	case 2:
		master := config.MasterRegion()
		if cfg.Region != master {
			return rc.SourceRegion == master && rc.SourceGroupID == warmup.GroupID(generation, master, cfg.ShardID)
		}
		slave := config.Regions[0].ID
		if slave == master {
			slave = config.Regions[1].ID
		}
		return len(rc.TargetRegions) == 1 && rc.TargetRegions[0] == slave
	default:
		// Cold-bootstrap activation currently supports at most two regions.
		return false
	}
}
