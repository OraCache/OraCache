package store

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"

	"github.com/OraCache/oracache/internal/partition"
)

const checkpointFormat = 3

type checkpoint struct {
	Format int    `json:"format"`
	Config Config `json:"config"`
	// Seq is the global revision counter; it also covers deleted revisions.
	Seq uint64 `json:"seq"`
	// Keys are ordered from most to least recently used (LRU front to back).
	Keys []checkpointKey `json:"keys"`
}

type checkpointKey struct {
	Key       string              `json:"key"`
	Versions  []checkpointVersion `json:"versions"`
	LatestRev uint64              `json:"latest_rev"`
	ExpiresAt int64               `json:"expires_at"`
}

type checkpointVersion struct {
	Rev  uint64 `json:"rev"`
	Data []byte `json:"data"`
}

// CaptureCheckpoint freezes LRU order and the retained version lists. Store
// owns each payload and never mutates its bytes. Sealing slice capacity forces
// the next Put to allocate; Delete and eviction already detach truncated lists.
func (s *Store) CaptureCheckpoint() func(context.Context, io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	type frozenKey struct {
		key       string
		versions  []Version
		latestRev uint64
		expiresAt int64
	}
	keys := make([]frozenKey, 0, len(s.entries))
	cfg, seq, used := s.cfg, s.seq, s.used
	for el := s.lru.Front(); el != nil; el = el.Next() {
		e := el.Value.(*entry)
		e.versions = e.versions[:len(e.versions):len(e.versions)]
		keys = append(keys, frozenKey{
			key:       e.key,
			versions:  e.versions,
			latestRev: e.latestRev,
			expiresAt: e.expiresAt,
		})
	}
	return func(ctx context.Context, w io.Writer) error {
		// Reserve from the live accounted size, including base64 expansion.
		// Escaped keys and revision metadata can make the exact size differ.
		if grower, ok := w.(interface{ Grow(int) }); ok && used <= math.MaxInt/2 {
			grower.Grow(int(used + used/3))
		}
		// Use encoding/json for keys and values, retaining the format-1
		// escaping, base64, and null/empty semantics. Bound scratch to one key.
		header, err := json.Marshal(checkpoint{Format: checkpointFormat, Config: cfg, Seq: seq, Keys: []checkpointKey{}})
		if err != nil {
			return err
		}
		// Leave the empty keys array open and emit its closing ]} after the loop.
		if _, err = w.Write(header[:len(header)-2]); err != nil {
			return err
		}
		versions := make([]checkpointVersion, 0)
		for i, k := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			versions = versions[:0]
			for _, v := range k.versions {
				versions = append(versions, checkpointVersion{Rev: v.Rev, Data: v.Data})
			}
			data, err := json.Marshal(checkpointKey{Key: k.key, Versions: versions, LatestRev: k.latestRev, ExpiresAt: k.expiresAt})
			if err != nil {
				return err
			}
			if i > 0 {
				if _, err := io.WriteString(w, ","); err != nil {
					return err
				}
			}
			if _, err = w.Write(data); err != nil {
				return err
			}
		}
		_, err = io.WriteString(w, "]}")
		return err
	}
}

// InitializeBootstrapExpiration gives restored keys without a deadline their
// initial TTL and returns the number of updated keys. Call it before
// publishing the first Raft snapshot.
func (s *Store) InitializeBootstrapExpiration(deadline int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var updated int64
	for _, e := range s.entries {
		if e.expiresAt == 0 {
			e.expiresAt = deadline
			updated++
		}
	}
	return updated
}

func (s *Store) Checkpoint() ([]byte, error) {
	var buf bytes.Buffer
	err := s.CaptureCheckpoint()(context.Background(), &buf)
	return buf.Bytes(), err
}

// WriteCheckpoint writes the same checkpoint format as Checkpoint one key at a
// time while holding the Store lock. Callers must discard partial output if
// writing fails.
func (s *Store) WriteCheckpoint(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	encoder := json.NewEncoder(w)
	if _, err := fmt.Fprintf(w, `{"format":%d,"config":`, checkpointFormat); err != nil {
		return fmt.Errorf("write checkpoint header: %w", err)
	}
	if err := encoder.Encode(s.cfg); err != nil {
		return fmt.Errorf("write checkpoint config: %w", err)
	}
	if _, err := fmt.Fprintf(w, `,"seq":%d,"keys":[`, s.seq); err != nil {
		return fmt.Errorf("write checkpoint sequence: %w", err)
	}
	for el := s.lru.Front(); el != nil; el = el.Next() {
		if el.Prev() != nil {
			if _, err := io.WriteString(w, ","); err != nil {
				return fmt.Errorf("write checkpoint separator: %w", err)
			}
		}
		if err := encoder.Encode(checkpointEntry(el.Value.(*entry))); err != nil {
			return fmt.Errorf("write checkpoint entry: %w", err)
		}
	}
	if _, err := io.WriteString(w, "]}"); err != nil {
		return fmt.Errorf("write checkpoint footer: %w", err)
	}
	return nil
}

func checkpointEntry(e *entry) checkpointKey {
	k := checkpointKey{Key: e.key, Versions: make([]checkpointVersion, len(e.versions)), LatestRev: e.latestRev, ExpiresAt: e.expiresAt}
	for i, v := range e.versions {
		k.Versions[i] = checkpointVersion{Rev: v.Rev, Data: v.Data}
	}
	return k
}

// Restore validates data completely and then replaces the whole state. On any
// error the current state is untouched. The checkpoint must have been taken
// with the same Config, otherwise eviction would no longer be deterministic.
func (s *Store) Restore(data []byte) error {
	return s.restore(data, restoreLocal, nil)
}

// RestoreReplica restores a replica's local checkpoint without enforcing the
// memory budget. Only the master decides which replicated contents to evict.
// Structural and configuration validation remains unchanged.
func (s *Store) RestoreReplica(data []byte) error {
	return s.restore(data, restoreLocalReplica, nil)
}

// ImportReplicationSnapshot installs a master's snapshot using the receiver's
// version and value limits. The master's memory budget determines key evictions,
// just as it does when applying individual mutations.
func (s *Store) ImportReplicationSnapshot(data []byte) error {
	return s.restore(data, importReplicationSnapshot, nil)
}

type checkpointRestoreMode uint8

const (
	restoreLocal checkpointRestoreMode = iota
	restoreLocalReplica
	importReplicationSnapshot
)

type snapshotPartition struct {
	id, count uint32
	rows      int64
}

// RestorePartition restores a cold-bootstrap checkpoint only if its keys and
// row count match the expected partition. On error the Store is unchanged.
func (s *Store) RestorePartition(data []byte, partitionID, partitionCount uint32, expectedRows int64) error {
	if partitionID >= partitionCount || partitionCount > partition.DefaultCount || expectedRows < 0 {
		return fmt.Errorf("store: invalid checkpoint partition or row count")
	}
	return s.restore(data, restoreLocal, &snapshotPartition{id: partitionID, count: partitionCount, rows: expectedRows})
}

func (s *Store) restore(data []byte, mode checkpointRestoreMode, target *snapshotPartition) error {
	var c checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return fmt.Errorf("store: decode checkpoint: %w", err)
	}
	if c.Format < 1 || c.Format > checkpointFormat {
		return fmt.Errorf("store: unsupported checkpoint format %d", c.Format)
	}
	if mode == importReplicationSnapshot {
		if err := c.Config.validate(); err != nil {
			return fmt.Errorf("store: invalid replication snapshot config: %w", err)
		}
	} else if c.Config != s.cfg {
		return fmt.Errorf("store: checkpoint config %+v differs from store config %+v", c.Config, s.cfg)
	}
	if target != nil && int64(len(c.Keys)) != target.rows {
		return fmt.Errorf("store: checkpoint has %d rows, expected %d", len(c.Keys), target.rows)
	}
	entries := make(map[string]*entry, len(c.Keys))
	lru := list.New()
	var used, trimmedBytes int64
	for i, k := range c.Keys {
		if k.Key == "" || entries[k.Key] != nil {
			return fmt.Errorf("store: checkpoint has an empty or duplicate key")
		}
		if target != nil && partition.Of(k.Key, target.count) != target.id {
			return fmt.Errorf("store: checkpoint entry %d belongs to another partition", i+1)
		}
		if n := len(k.Versions); k.Versions == nil || n > c.Config.MaxVersions || (target != nil && n == 0) {
			return fmt.Errorf("store: checkpoint entry %d has %d versions", i+1, n)
		}
		if k.ExpiresAt < 0 {
			return fmt.Errorf(
				"store: checkpoint key %q has an invalid expiration deadline",
				k.Key,
			)
		}
		e := &entry{key: k.Key, expiresAt: k.ExpiresAt}
		first := max(0, len(k.Versions)-s.cfg.MaxVersions)
		var prev uint64
		for versionIndex, v := range k.Versions {
			if v.Rev <= prev || v.Rev > c.Seq || len(v.Data) > c.Config.MaxValueBytes {
				return fmt.Errorf("store: checkpoint entry %d has an invalid version", i+1)
			}
			prev = v.Rev
			if versionIndex < first {
				trimmedBytes += int64(versionOverhead + len(v.Data))
				continue
			}
			if len(v.Data) > s.cfg.MaxValueBytes {
				return fmt.Errorf("store: checkpoint entry %d exceeds the receiver's value limit", i+1)
			}
			e.versions = append(e.versions, Version{Rev: v.Rev, Data: v.Data})
		}
		if c.Format < 3 {
			// Legacy checkpoints only retained the surviving versions.
			k.LatestRev = prev
		}
		if k.LatestRev == 0 || k.LatestRev < prev || k.LatestRev > c.Seq {
			return fmt.Errorf("store: checkpoint entry %d has an invalid latest revision", i+1)
		}
		e.latestRev = k.LatestRev
		e.size = e.computeSize()
		used += e.size
		e.elem = lru.PushBack(e)
		entries[k.Key] = e
	}
	sourceBytes := used + trimmedBytes
	if mode != restoreLocalReplica &&
		sourceBytes > c.Config.MaxBytes &&
		!(target == nil && len(entries) == 1 && len(c.Keys[0].Versions) <= 1) {
		return fmt.Errorf("store: checkpoint uses %d bytes, over the %d limit", sourceBytes, c.Config.MaxBytes)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq, s.entries, s.lru, s.used = c.Seq, entries, lru, used
	return nil
}
