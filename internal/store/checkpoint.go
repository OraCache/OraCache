package store

import (
	"bytes"

	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"

	"github.com/OraCache/oracache/internal/partition"
)

const checkpointFormat = 4

// Formats 3 and 5 use base64 keys for bucket transfers. Formats 1 and 2 have
// literal keys, including strings which happen to be valid base64.
// Formats 4 and 5 preserve the CAS revision independently of history.
const bucketCheckpointFormat = 5

// MaxBucketCheckpointBytes bounds the complete JSON image of a full Store.
// Each base64 string adds at most 4*n/3 + 8/3 bytes inside its quotes.
// Key metadata costs up to 94 bytes including TTL and CAS, a version's at most 39 (20-digit
// revision, quotes and comma), or 41 with null. These fit in 3/2 of the
// 64 and 32 bytes already charged to Store. Each optional timestamp or
// watermark costs at most 35 bytes (charged 24). The header fits in 256 bytes.
func (s *Store) MaxBucketCheckpointBytes() int64 {
	const header = 256
	n := s.cfg.MaxBytes
	if n > math.MaxInt64-n/2-header {
		return math.MaxInt64
	}
	return header + n + n/2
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
	MaxVersion *int64              `json:"max_version,omitempty"`
	Key        string              `json:"key"`
	Versions   []checkpointVersion `json:"versions"`
	LatestRev  uint64              `json:"latest_rev"`
	ExpiresAt  int64               `json:"expires_at"`
}

type checkpointVersion struct {
	Timestamp *int64 `json:"version,omitempty"`
	Rev       uint64 `json:"rev"`
	Data      []byte `json:"data"`
}

// Each size includes a trailing comma. The last version's comma replaces
// the key's trailing comma. Only BEGIN needs this exact accounting.
func versionBytes(v stored) int64 {
	n := len(`{"rev":0,"data":},`)
	for rev := v.Rev; rev >= 10; rev /= 10 {
		n++
	}
	if v.Timestamp != nil {
		n += len(`,"version":`) + len(strconv.FormatInt(*v.Timestamp, 10))
	}
	size := v.dataLen()
	if size == 0 {
		return int64(n + len("null"))
	}
	return int64(n + 2 + base64.StdEncoding.EncodedLen(size))
}

func (e *entry) checkpointSize() int64 {
	n := int64(len(`{"key":"","versions":[],"latest_rev":0,"expires_at":0}`) + base64.StdEncoding.EncodedLen(len(e.key)))
	if e.maxVersion != nil {
		n += int64(len(`,"max_version":`) + len(strconv.FormatInt(*e.maxVersion, 10)))
	}
	if len(e.versions) == 0 {
		n++
	} // No version comma to reuse.
	for rev := e.latestRev; rev >= 10; rev /= 10 {
		n++
	}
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
		maxVersion *int64
		key        string
		versions   []stored
		latestRev  uint64
		expiresAt  int64
	}
	header, err := json.Marshal(checkpoint{Format: format, Config: s.cfg, Seq: s.seq, Keys: []checkpointKey{}})
	if err != nil {
		return nil, err
	}
	size := int64(len(header))
	var keys []frozenKey
	if keep == nil {
		used := s.used + s.tombstoneBytes
		size += used + used/2
		keys = make([]frozenKey, 0, len(s.entries))
	}
	if size > limit {
		return nil, ErrNoSpace
	}
	s.order.Descend(func(it recency) bool {
		e := s.entries[it.key]
		if keep != nil {
			if !keep(e.key) {
				return true
			}
			size += e.checkpointSize()
			if len(keys) == 0 {
				size-- // no comma after the last key
			}
			if size > limit {
				return false
			}
		}
		keys = append(keys, frozenKey{e.maxVersion, e.key, e.versions, e.latestRev, e.expiresAt})
		return true
	})
	if size > limit {
		return nil, ErrNoSpace
	}
	encode := func(ctx context.Context, w io.Writer) error {
		if grower, ok := w.(interface{ Grow(int) }); ok && size <= math.MaxInt {
			grower.Grow(int(size))
		}
		// Leave the empty keys array open and emit its closing ]} after the loop.
		if _, err := w.Write(header[:len(header)-2]); err != nil {
			return err
		}
		versions := make([]checkpointVersion, 0)
		for i, k := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			versions = versions[:0]
			for _, v := range k.versions {
				versions = append(versions, checkpointVersion{Timestamp: v.Timestamp, Rev: v.Rev, Data: v.ref.data()})
			}
			key := k.key
			if format == bucketCheckpointFormat {
				key = base64.StdEncoding.EncodeToString([]byte(key))
			}
			data, err := json.Marshal(checkpointKey{MaxVersion: k.maxVersion, Key: key, Versions: versions, LatestRev: k.latestRev, ExpiresAt: k.expiresAt})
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
	var writeErr error
	first := true
	s.order.Descend(func(it recency) bool {
		if !first {
			if _, err := io.WriteString(w, ","); err != nil {
				writeErr = fmt.Errorf("write checkpoint separator: %w", err)
				return false
			}
		}
		first = false
		if err := encoder.Encode(checkpointEntry(s.entries[it.key])); err != nil {
			writeErr = fmt.Errorf("write checkpoint entry: %w", err)
			return false
		}
		return true
	})
	if writeErr != nil {
		return writeErr
	}
	if _, err := io.WriteString(w, "]}"); err != nil {
		return fmt.Errorf("write checkpoint footer: %w", err)
	}
	return nil
}

func checkpointEntry(e *entry) checkpointKey {
	k := checkpointKey{MaxVersion: e.maxVersion, Key: e.key, LatestRev: e.latestRev, Versions: make([]checkpointVersion, len(e.versions)), ExpiresAt: e.expiresAt}
	for i, v := range e.versions {
		k.Versions[i] = checkpointVersion{Timestamp: v.Timestamp, Rev: v.Rev, Data: v.ref.data()}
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
	bucket := c.Format == 3 || c.Format == bucketCheckpointFormat
	if c.Format < 1 || c.Format > bucketCheckpointFormat {
		return fmt.Errorf("store: unsupported checkpoint format %d", c.Format)
	}
	if c.Config.StaleVersionPolicy == "" {
		c.Config.StaleVersionPolicy = s.cfg.StaleVersionPolicy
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
	st := newState(s.cfg)
	front := make([]*entry, 0, len(c.Keys))
	var used, trimmedBytes int64
	for i, k := range c.Keys {
		if bucket {
			raw, err := base64.StdEncoding.DecodeString(k.Key)
			if err != nil {
				return fmt.Errorf("store: invalid encoded checkpoint key: %w", err)
			}
			k.Key = string(raw)
		}
		if k.Key == "" || st.entries[k.Key] != nil {
			return fmt.Errorf("store: checkpoint has an empty or duplicate key")
		}
		if target != nil && partition.Of(k.Key, target.count) != target.id {
			return fmt.Errorf("store: checkpoint entry %d belongs to another partition", i+1)
		}
		if n := len(k.Versions); k.Versions == nil || n > c.Config.MaxVersions || (n == 0 && (target != nil || c.Format < checkpointFormat)) {
			return fmt.Errorf("store: checkpoint entry %d has %d versions", i+1, n)
		}
		if k.ExpiresAt < 0 {
			return fmt.Errorf(
				"store: checkpoint key %q has an invalid expiration deadline",
				k.Key,
			)
		}
		e := &entry{key: k.Key, expiresAt: k.ExpiresAt, maxVersion: k.MaxVersion}
		first := max(0, len(k.Versions)-s.cfg.MaxVersions)
		var latest uint64
		seen := make(map[uint64]bool)
		for versionIndex, v := range k.Versions {
			if v.Rev == 0 || seen[v.Rev] || v.Rev > c.Seq || len(v.Data) > c.Config.MaxValueBytes || int64(len(k.Key))+int64(len(v.Data))+recordHeader > maxRecord {
				return fmt.Errorf("store: checkpoint entry %d has an invalid version", i+1)
			}
			if v.Timestamp != nil && (k.MaxVersion == nil || *v.Timestamp > *k.MaxVersion) {
				return fmt.Errorf("store: invalid checkpoint timestamp")
			}
			if versionIndex > 0 {
				prev := k.Versions[versionIndex-1]
				if !ordered(prev.Rev, prev.Timestamp, v.Rev, v.Timestamp) {
					return fmt.Errorf("store: unordered checkpoint history")
				}
			}
			seen[v.Rev] = true
			latest = max(latest, v.Rev)
			if versionIndex < first {
				trimmedBytes += versionSize(len(v.Data), v.Timestamp)
				continue
			}
			if len(v.Data) > s.cfg.MaxValueBytes {
				return fmt.Errorf("store: checkpoint entry %d exceeds the receiver's value limit", i+1)
			}
			e.versions = append(e.versions, stored{Timestamp: v.Timestamp, Rev: v.Rev, ref: st.arena.add(k.Key, v.Rev, v.Data)})
		}
		if c.Format < checkpointFormat {
			k.LatestRev = latest
		}
		if k.LatestRev == 0 && (k.MaxVersion == nil || k.ExpiresAt != 0) || k.LatestRev < latest || k.LatestRev > c.Seq {
			return fmt.Errorf("store: checkpoint entry %d has an invalid latest revision", i+1)
		}
		e.latestRev = k.LatestRev
		e.size = e.computeSize()
		if e.latestRev != 0 {
			used += e.size
		}
		front = append(front, e)
		st.entries[k.Key] = e
	}
	st.setOrder(front)
	sourceBytes := used + trimmedBytes + st.tombstoneBytes
	if mode != restoreLocalReplica &&
		sourceBytes > c.Config.MaxBytes &&
		!(!bucket && target == nil && len(st.entries) == 1 && len(c.Keys[0].Versions) <= 1 && c.Keys[0].MaxVersion == nil) {
		return fmt.Errorf("store: checkpoint uses %d bytes, over the %d limit", sourceBytes, c.Config.MaxBytes)
	}

	st.used = used
	return s.install(c.Seq, st, staged, allowEviction)
}

func (s *Store) install(seq uint64, st state, staged *Store, allowEviction bool) error {
	next := Store{cfg: s.cfg, state: st}
	if err := next.ReserveImport(staged, allowEviction); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq, s.state = seq, next.state
	return nil
}
