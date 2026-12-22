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
	Enabled  bool
	MaxBytes int64 // zero selects 8 MiB
}

func (c IdempotencyConfig) policy(wire int64, sc store.Config, rc replication.Config, buckets bool) (string, int64, error) {
	if !c.Enabled {
		return "", 0, nil
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = 8 << 20
	}
	if wire == 0 {
		wire = shardraft.DefaultMaxWireBytes
	}
	if c.MaxBytes < 1 || c.MaxBytes > 64<<20 {
		return "", 0, fmt.Errorf("idempotency: invalid registry limit")
	}
	// A JSON key byte can expand sixfold; Store's existing per-key/version
	// charges cover the fixed JSON fields. Reserve for membership history,
	// transport and envelope before assigning the registry its own budget.
	reserved := (8 << 20) + c.MaxBytes
	if wire <= reserved {
		return "", 0, fmt.Errorf("idempotency: registry budget exceeds Raft snapshot limit")
	}
	// Bucket snapshots use base64 keys and a protobuf envelope. Their
	// own ValidateCheckpointBudget accounts for all three components.
	if !buckets {
		remaining := wire - reserved
		if sc.MaxBytes > remaining/6 {
			return "", 0, fmt.Errorf("idempotency: Store and registry budgets exceed Raft snapshot limit")
		}
		if len(rc.TargetRegions) != 0 && rc.OutboxBytesLimit > remaining-6*sc.MaxBytes {
			return "", 0, fmt.Errorf("idempotency: outbox budget exceeds Raft snapshot limit")
		}
	}
	// Keep the v1 fingerprint used by existing groups and snapshots. The
	// legacy field retains its original default. Routing uses the CP view.
	type v1Settings struct {
		Enabled        bool
		PartitionCount uint32
		MaxBytes       int64
	}
	settings, err := json.Marshal(struct {
		Idempotency v1Settings
		Store       store.Config
		Replication replication.Config
		Wire        int64
	}{v1Settings{Enabled: c.Enabled, PartitionCount: 1, MaxBytes: c.MaxBytes}, sc, rc, wire})
	if err != nil {
		return "", 0, err
	}
	return fmt.Sprintf("idempotency_v1/write-fields:%x", sha256.Sum256(settings)), c.MaxBytes, nil
}
