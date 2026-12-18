package replication

import "fmt"

// Config describes one-way replication for a single Raft group.
type Config struct {
	TargetRegion  string
	SourceRegion  string
	SourceGroupID string
	OutboxLimit   int // zero selects 10000 events
}

func (c Config) Normalize(region string) (Config, error) {
	if c.OutboxLimit == 0 {
		c.OutboxLimit = 10000
	}
	if c.OutboxLimit < 1 {
		return Config{}, fmt.Errorf("replication: outbox limit must be positive")
	}
	if c.TargetRegion != "" && (c.TargetRegion == region || c.SourceRegion != "" || c.SourceGroupID != "") {
		return Config{}, fmt.Errorf("replication: source needs a different target region without an incoming stream")
	}
	if (c.SourceRegion == "") != (c.SourceGroupID == "") || (c.SourceRegion != "" && c.SourceRegion == region) {
		return Config{}, fmt.Errorf("replication: incoming stream needs a different source region and its group ID")
	}
	return c, nil
}
