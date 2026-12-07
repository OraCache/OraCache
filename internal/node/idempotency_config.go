package node

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"

	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
)

// IdempotencyConfig opts this binary into idempotency_v1. A Raft Group
// enables it only after confirming matching settings on every member.
type IdempotencyConfig struct {
	Enabled        bool
	PartitionCount uint32 // zero selects the standalone profile (one Partition)
	MaxBytes       int64  // zero selects 8 MiB
}

func (c IdempotencyConfig) policy(shard uint32, wire int64, sc store.Config, rc replication.Config) (string, IdempotencyConfig, error) {
	if !c.Enabled {
		return "", IdempotencyConfig{}, nil
	}
	if c.PartitionCount == 0 {
		c.PartitionCount = 1
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = 8 << 20
	}
	if wire == 0 {
		wire = shardraft.DefaultMaxWireBytes
	}
	if shard >= c.PartitionCount || c.MaxBytes < 1 || c.MaxBytes > 64<<20 {
		return "", c, fmt.Errorf("idempotency: invalid Partition or registry limit")
	}
	// A JSON key byte can expand sixfold; Store's existing per-key/version
	// charges cover the fixed JSON fields. Reserve for membership history,
	// transport and envelope before assigning the registry its own budget.
	reserved := (8 << 20) + c.MaxBytes
	if wire <= reserved {
		return "", c, fmt.Errorf("idempotency: registry budget exceeds Raft snapshot limit")
	}
	remaining := wire - reserved
	if sc.MaxBytes > remaining/6 {
		return "", c, fmt.Errorf("idempotency: Store and registry budgets exceed Raft snapshot limit")
	}
	remaining -= 6 * sc.MaxBytes
	if rc.TargetRegion != "" {
		// The leader already limits every write command to 16 MiB. A legacy
		// write can still use a long key, so reserve for that upper bound.
		eventBytes := 6*min(sc.MaxBytes, 16<<20) + 128
		if int64(rc.OutboxLimit) > remaining/eventBytes {
			return "", c, fmt.Errorf("idempotency: outbox budget exceeds Raft snapshot limit")
		}
	}
	settings, err := json.Marshal(struct {
		Idempotency IdempotencyConfig
		Store       store.Config
		Replication replication.Config
		Wire        int64
	}{c, sc, rc, wire})
	if err != nil {
		return "", c, err
	}
	return fmt.Sprintf("idempotency_v1/write-fields:%x", sha256.Sum256(settings)), c, nil
}
