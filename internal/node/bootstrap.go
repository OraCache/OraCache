package node

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/OraCache/oracache/internal/warmup"
	"github.com/OraCache/oracache/shardraft"
)

func (n *Node) bootstrapMarker() string {
	source := n.cfg.BootstrapManifest
	if source == "" {
		source = n.cfg.BootstrapSnapshot
	}
	return filepath.Join(filepath.Dir(source), fmt.Sprintf(".bootstrapped-%x", sha256.Sum256([]byte(n.cfg.GroupID))))
}

func (n *Node) claimBootstrap() error {
	marker := n.bootstrapMarker()
	file, err := os.OpenFile(marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errors.Is(err, os.ErrExist) {
		return fmt.Errorf("this Raft group has already bootstrapped on this volume: %w", err)
	}
	if err != nil {
		return fmt.Errorf("create one-time bootstrap marker: %w", err)
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return fmt.Errorf("sync bootstrap marker: %w", err)
	}
	volume, err := os.Open(filepath.Dir(marker))
	if err != nil {
		return fmt.Errorf("open bootstrap directory: %w", err)
	}
	if err := errors.Join(volume.Sync(), volume.Close()); err != nil {
		return fmt.Errorf("sync bootstrap directory: %w", err)
	}
	return nil
}

func (n *Node) restoreBootstrap() error {
	if _, err := os.Lstat(n.bootstrapMarker()); err == nil {
		return fmt.Errorf("this Raft group has already bootstrapped on this volume: %w", os.ErrExist)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect bootstrap marker: %w", err)
	}
	cfg := n.cfg
	wireLimit := cfg.MaxRaftWireBytes
	if wireLimit == 0 {
		wireLimit = shardraft.DefaultMaxWireBytes
	}
	wireLimit -= warmup.SnapshotEnvelopeReserve
	if cfg.BootstrapManifest == "" {
		if cfg.ShardID != 0 || cfg.InitialShards > 1 {
			return fmt.Errorf("a standalone snapshot supports only a single-partition deployment")
		}
		data, err := warmup.ReadSnapshot(cfg.BootstrapSnapshot, cfg.BootstrapSnapshotSHA256, wireLimit)
		if err != nil {
			return err
		}
		if err := n.store.Restore(data); err != nil {
			return err
		}
		if stats := n.store.Stats(); stats.Keys == 0 || stats.Bytes > n.store.Config().MaxBytes {
			return fmt.Errorf("standalone snapshot must contain data within the Store budget")
		}
		n.bootstrapPartitionCount = 1
		return n.initializeBootstrapExpiration(int64(len(data)), wireLimit)
	}
	manifest, err := warmup.ReadManifest(cfg.BootstrapManifest)
	if err != nil {
		return fmt.Errorf("read bootstrap manifest: %w", err)
	}
	if cfg.BucketRouting && manifest.PartitionCount != cfg.InitialShards {
		return fmt.Errorf("manifest has %d partitions, bucket topology starts with %d shards", manifest.PartitionCount, cfg.InitialShards)
	}
	if cfg.BootstrapGeneration != manifest.Generation || cfg.ShardID >= manifest.PartitionCount ||
		cfg.GroupID != warmup.GroupID(manifest.Generation, cfg.Region, cfg.ShardID) {
		return fmt.Errorf("manifest does not match the bootstrap generation, partition and Raft group")
	}
	entry := manifest.Partitions[cfg.ShardID]
	path := filepath.Join(filepath.Dir(cfg.BootstrapManifest), entry.File)
	data, err := warmup.ReadSnapshot(path, entry.SHA256, min(entry.Size, wireLimit))
	if err != nil {
		return fmt.Errorf("read checkpoint for partition %d: %w", cfg.ShardID, err)
	}
	if int64(len(data)) != entry.Size {
		return fmt.Errorf("checkpoint size does not match manifest for partition %d", cfg.ShardID)
	}
	if err := n.store.RestorePartition(data, cfg.ShardID, manifest.PartitionCount, entry.Rows); err != nil {
		return fmt.Errorf("restore checkpoint for partition %d: %w", cfg.ShardID, err)
	}
	n.bootstrapPartitionCount = manifest.PartitionCount
	return n.initializeBootstrapExpiration(int64(len(data)), wireLimit)
}

func (n *Node) initializeBootstrapExpiration(inputBytes, limit int64) error {
	if n.cfg.TTL == 0 {
		return nil
	}
	updated := n.store.InitializeBootstrapExpiration(time.Now().Add(n.cfg.TTL).UnixMilli())
	// A legacy checkpoint may omit the field entirely. Count the rewritten
	// checkpoint near the limit before a failed publish can consume the marker.
	const maxBytesPerDeadline = int64(len(`,"expires_at":9223372036854775807`) + 1)
	if updated <= (limit-inputBytes)/maxBytesPerDeadline {
		return nil
	}
	remaining := bootstrapCheckpointBudget(limit)
	return n.store.WriteCheckpoint(&remaining)
}

type bootstrapCheckpointBudget int64

func (b *bootstrapCheckpointBudget) Write(data []byte) (int, error) {
	if int64(len(data)) > int64(*b) {
		return 0, errors.New("checkpoint with initialized TTL exceeds the Raft wire budget")
	}
	*b -= bootstrapCheckpointBudget(len(data))
	return len(data), nil
}
