package cpconfig

import (
	"fmt"
	"strconv"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
)

// GroupsByShard is the same prepared catalog used to plan and validate moves.
func (c *Config) GroupsByShard() map[string]map[string]string {
	groups := make(map[string]map[string]string)
	for _, p := range c.Partitions {
		id := strconv.FormatUint(uint64(p.PartitionID), 10)
		if groups[id] == nil {
			groups[id] = make(map[string]string)
		}
		groups[id][p.Region] = p.GroupID
	}
	return groups
}

// ValidateTopology rejects partial maps before replacing any cached routes.
// The regions may have different current owners while following the same plan.
func (c *Config) ValidateTopology(top *spb.Topology) error {
	if top == nil {
		return nil
	}
	if c == nil || top.Revision == 0 || top.MasterRegion != c.MasterRegion() || len(top.Current) != len(c.Regions) || len(top.Target) != int(partition.DefaultCount) {
		return fmt.Errorf("%w: incomplete bucket topology", ErrInvalidConfig)
	}
	if n := max(1, top.InitialShards); n > c.PartitionCount || partition.DefaultCount%n != 0 {
		return fmt.Errorf("%w: incompatible initial shard count %d", ErrInvalidConfig, n)
	}
	groups := c.GroupsByShard()
	for _, region := range c.Regions {
		routes := top.Current[region.ID].GetBuckets()
		if len(routes) != len(top.Target) {
			return fmt.Errorf("%w: missing routes for %s", ErrInvalidConfig, region.ID)
		}
		for id, r := range routes {
			if r.GetEpoch() == 0 || r.GroupId == "" || groups[r.ShardId][region.ID] != r.GroupId || groups[top.Target[id]][region.ID] == "" {
				return fmt.Errorf("%w: invalid owner for %s bucket %d", ErrInvalidConfig, region.ID, id)
			}
		}
	}
	return nil
}
