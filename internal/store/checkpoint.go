package store

import (
	"bytes"
	"container/list"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"

	"github.com/OraCache/oracache/internal/partition"
)

const checkpointFormat = 2

// Format 3 uses base64 keys for bucket transfers. Formats 1 and 2 have
// literal keys, including strings which happen to be valid base64.
const bucketCheckpointFormat = 3

// MaxBucketCheckpointBytes bounds the complete JSON image of a full Store.
// Each base64 string adds at most 4*n/3 + 8/3 bytes inside its quotes.
// Key metadata costs up to 57 bytes including TTL, a version's at most 39 (20-digit
// revision, quotes and comma), or 41 with null. These fit in 4/3 of the
// 64 and 32 bytes already charged to Store. The header fits in 256 bytes.
func (s *Store) MaxBucketCheckpointBytes() int64 {
	const header = 256
	n := s.cfg.MaxBytes
	if n > math.MaxInt64-n/3-header {
		return math.MaxInt64
	}
	return header + n + n/3
}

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
	ExpiresAt int64               `json:"expires_at"`
}

type checkpointVersion struct {
	Rev  uint64 `json:"rev"`
	Data []byte `json:"data"`
}

// Each size includes a trailing comma. The last version's comma replaces
// the key's trailing comma. Only BEGIN needs this exact accounting.
func versionBytes(v Version) int64 {
	n := len(`{"rev":0,"data":},`)
	for rev := v.Rev; rev >= 10; rev /= 10 {
		n++
	}
	if v.Data == nil {
		return int64(n + len("null"))
	}
	return int64(n + 2 + base64.StdEncoding.EncodedLen(len(v.Data)))
}

func (e *entry) checkpointSize() int64 {
	n := int64(len(`{"key":"","versions":[],"expires_at":0}`) + base64.StdEncoding.EncodedLen(len(e.key)))
	for deadline := e.expiresAt; deadline >= 10; deadline /= 10 {
		n++
	}
	for _, v := range e.versions {
		n += versionBytes(v)
	}
	return n
}

// CaptureCheckpoint freezes LRU order and the retained version lists. Store
// owns each payload and never mutates its bytes. Put, Delete and replica
// updates build new version lists before publishing them.
func (s *Store) CaptureCheckpoint() func(context.Context, io.Writer) error {
	return s.captureCheckpoint(checkpointFormat)
}

// CaptureBucketCheckpoint bounds key expansion for the Raft transfer budget.
func (s *Store) CaptureBucketCheckpoint() func(context.Context, io.Writer) error {
	return s.captureCheckpoint(bucketCheckpointFormat)
}

func (s *Store) captureCheckpoint(format int) func(context.Context, io.Writer) error {
	image, err := s.captureSubset(nil, math.MaxInt64, format)
	if err != nil {
		return func(context.Context, io.Writer) error { return err }
	}
	return image.encode
}

// CheckpointImage holds immutable versions until the caller encodes them.
type CheckpointImage struct {
	Size   int64 // exact for a filtered image, upper bound for the full Store
	encode func(context.Context, io.Writer) error
}

func (image *CheckpointImage) Bytes() ([]byte, error) {
	var buf bytes.Buffer
	if err := image.encode(context.Background(), &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// CaptureSubset freezes matching keys in one pass. A nil filter captures
// the full Store without walking the version lists in the Raft owner loop.
func (s *Store) CaptureSubset(keep func(string) bool, limit int64) (*CheckpointImage, error) {
	return s.captureSubset(keep, limit, bucketCheckpointFormat)
}

func (s *Store) captureSubset(keep func(string) bool, limit int64, format int) (*CheckpointImage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	type frozenKey struct {
		key       string
		versions  []Version
		expiresAt int64
	}
	header, err := json.Marshal(checkpoint{Format: format, Config: s.cfg, Seq: s.seq, Keys: []checkpointKey{}})
	if err != nil {
		return nil, err
	}
	size := int64(len(header))
	var keys []frozenKey
	if keep == nil {
		size += s.used + s.used/3
		keys = make([]frozenKey, 0, len(s.entries))
	}
	if size > limit {
		return nil, ErrNoSpace
	}
	for el := s.lru.Front(); el != nil; el = el.Next() {
		e := el.Value.(*entry)
		if keep != nil {
			if !keep(e.key) {
				continue
			}
			size += e.checkpointSize()
			if len(keys) == 0 {
				size-- // no comma after the last key
			}
			if size > limit {
				return nil, ErrNoSpace
			}
		}
		keys = append(keys, frozenKey{e.key, e.versions[:len(e.versions):len(e.versions)], e.expiresAt})
	}
	encode := func(ctx context.Context, w io.Writer) error {
		if grower, ok := w.(interface{ Grow(int) }); ok && size <= math.MaxInt {
			grower.Grow(int(size))
		}
		// Leave the empty keys array open and emit its closing ]} after the loop.
		if _, err := w.Write(header[:len(header)-2]); err != nil {
			return err
		}
		var versions []checkpointVersion
		for i, k := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			versions = versions[:0]
			for _, v := range k.versions {
				versions = append(versions, checkpointVersion{Rev: v.Rev, Data: v.Data})
			}
			key := k.key
			if format == bucketCheckpointFormat {
				key = base64.StdEncoding.EncodeToString([]byte(key))
			}
			data, err := json.Marshal(checkpointKey{Key: key, Versions: versions, ExpiresAt: k.expiresAt})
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
		_, err := io.WriteString(w, "]}")
		return err
	}
	return &CheckpointImage{Size: size, encode: encode}, nil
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
	k := checkpointKey{Key: e.key, Versions: make([]checkpointVersion, len(e.versions)), ExpiresAt: e.expiresAt}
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
	return s.restoreImage(data, mode, target, nil, false)
}

// RestoreWithImport checks the staged bucket before publishing the new state.
func (s *Store) RestoreWithImport(data []byte, staged *Store, allowEviction bool) error {
	return s.restoreImage(data, restoreLocal, nil, staged, allowEviction)
}

func (s *Store) restoreImage(data []byte, mode checkpointRestoreMode, target *snapshotPartition, staged *Store, allowEviction bool) error {
	var c checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return fmt.Errorf("store: decode checkpoint: %w", err)
	}
	if c.Format != 1 && c.Format != checkpointFormat && c.Format != bucketCheckpointFormat {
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
		if c.Format == bucketCheckpointFormat {
			raw, err := base64.StdEncoding.DecodeString(k.Key)
			if err != nil {
				return fmt.Errorf("store: invalid encoded checkpoint key: %w", err)
			}
			k.Key = string(raw)
		}
		if k.Key == "" || entries[k.Key] != nil {
			return fmt.Errorf("store: checkpoint has an empty or duplicate key")
		}
		if target != nil && partition.Of(k.Key, target.count) != target.id {
			return fmt.Errorf("store: checkpoint entry %d belongs to another partition", i+1)
		}
		if n := len(k.Versions); n == 0 || n > c.Config.MaxVersions {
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
		e.size = e.computeSize()
		used += e.size
		e.elem = lru.PushBack(e)
		entries[k.Key] = e
	}
	sourceBytes := used + trimmedBytes
	if mode != restoreLocalReplica &&
		sourceBytes > c.Config.MaxBytes &&
		!(c.Format != bucketCheckpointFormat && target == nil && len(entries) == 1 && len(c.Keys[0].Versions) == 1) {
		return fmt.Errorf("store: checkpoint uses %d bytes, over the %d limit", sourceBytes, c.Config.MaxBytes)
	}

	next := Store{cfg: s.cfg, entries: entries, used: used}
	if err := next.ReserveImport(staged, allowEviction); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq, s.entries, s.lru, s.used, s.reserved = c.Seq, entries, lru, used, next.reserved
	return nil
}
