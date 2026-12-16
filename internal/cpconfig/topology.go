package cpconfig

import (
	"fmt"
	"strconv"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
)

// ValidateTopology rejects partial maps before replacing any cached routes.
// The regions may have different current owners while following the same plan.
func (c *Config) ValidateTopology(top *spb.Topology) error {
	if top == nil {
		return nil
	}
	if c == nil || top.Revision == 0 || top.MasterRegion != c.MasterRegion() || len(top.Current) != len(c.Regions) || len(top.Target) != int(partition.DefaultCount) {
		return fmt.Errorf("%w: incomplete bucket topology", ErrInvalidConfig)
	}
	groups := make(map[string]map[string]string)
	for _, p := range c.Partitions {
		if groups[p.Region] == nil {
			groups[p.Region] = map[string]string{}
		}
		groups[p.Region][strconv.FormatUint(uint64(p.PartitionID), 10)] = p.GroupID
	}
	for _, region := range c.Regions {
		routes := top.Current[region.ID].GetBuckets()
		if len(routes) != len(top.Target) {
			return fmt.Errorf("%w: missing routes for %s", ErrInvalidConfig, region.ID)
		}
		catalog := groups[region.ID]
		for id, r := range routes {
			if r.GetEpoch() == 0 || r.GroupId == "" || catalog[r.ShardId] != r.GroupId || catalog[top.Target[id]] == "" {
				return fmt.Errorf("%w: invalid owner for %s bucket %d", ErrInvalidConfig, region.ID, id)
			}
		}
	}
	return nil
}
