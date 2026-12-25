package cpconfig

import (
	"fmt"
	"strings"

	"github.com/OraCache/oracache/internal/warmup"
)

// BootstrapShards determines initial bucket ownership. Bundle files are partitioned by hash % N. The corresponding groups
// must form a contiguous prefix and use one generation across all regions.
func (cfg *Config) BootstrapShards() (uint32, error) {
	var generation string
	var n uint32
	for _, p := range cfg.Partitions {
		if path, ok := strings.CutPrefix(p.GroupID, warmup.GroupIDPrefix); ok {
			g, _, ok := strings.Cut(path, "/")
			if !ok || g == "" || generation != "" && generation != g {
				return 0, fmt.Errorf("inconsistent warmup generation for %q", p.GroupID)
			}
			generation, n = g, max(n, p.PartitionID+1)
		}
	}
	for _, p := range cfg.Partitions {
		if p.PartitionID < n && p.GroupID != warmup.GroupID(generation, p.Region, p.PartitionID) {
			return 0, fmt.Errorf("expected warmup group for %s/%d", p.Region, p.PartitionID)
		}
	}
	if cfg.InitialShards != 0 && n != 0 && cfg.InitialShards != n {
		return 0, fmt.Errorf("initial_shards=%d conflicts with %d warmup shards", cfg.InitialShards, n)
	}
	return max(1, n, cfg.InitialShards), nil
}
