package warmup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
)

// SnapshotEnvelopeReserve covers the Raft wire and initial membership metadata.
const SnapshotEnvelopeReserve = 2 << 20

// Snapshot builds the Store checkpoint for a fresh group. Any duplicate input
// key or eviction aborts the build so the snapshot contains the entire dump.
func Snapshot(ctx context.Context, in io.Reader, cfg store.Config) ([]byte, Stats, error) {
	dst, stats, err := snapshotStore(ctx, in, cfg)
	if err != nil {
		return nil, stats, err
	}
	if stats.Rows == 0 {
		return nil, stats, fmt.Errorf("dump contains no records")
	}
	data, err := dst.Checkpoint()
	if err != nil {
		return nil, stats, err
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	if int64(len(data)) > shardraft.DefaultMaxWireBytes-SnapshotEnvelopeReserve {
		return nil, stats, fmt.Errorf("snapshot exceeds the default Raft wire limit")
	}
	return data, stats, nil
}

func snapshotStore(ctx context.Context, in io.Reader, cfg store.Config) (*store.Store, Stats, error) {
	var stats Stats
	dst, err := store.New(cfg)
	if err != nil {
		return nil, stats, err
	}
	var absent uint64
	err = scan(in, dst.Config().MaxValueBytes, func(line int64, row record) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		result, err := dst.Put(row.Key, row.Data, &absent)
		if err != nil {
			return fmt.Errorf("snapshot line %d: %w", line, err)
		}
		if result.Status != store.PutOK {
			return fmt.Errorf("snapshot line %d: expected a unique key within the Store limits", line)
		}
		stats.Rows++
		stats.PayloadBytes += int64(len(row.Data))
		if current := dst.Stats(); int64(current.Keys) != stats.Rows || current.Bytes > dst.Config().MaxBytes {
			return fmt.Errorf("snapshot line %d: Store budget is too small for the dump", line)
		}
		return nil
	})
	if err != nil {
		return nil, stats, err
	}
	return dst, stats, nil
}

// ReadSnapshot loads a regular local file within the wire budget and verifies
// the operator-pinned checksum before the group can start.
func ReadSnapshot(path, digest string, maxBytes int64) ([]byte, error) {
	expected, err := hex.DecodeString(digest)
	if err != nil || len(expected) != sha256.Size {
		return nil, fmt.Errorf("snapshot SHA-256 must be 64 hex digits")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxBytes {
		return nil, fmt.Errorf("snapshot must be a nonempty regular file within the Raft wire limit")
	}
	data := make([]byte, int(info.Size()))
	if _, err := io.ReadFull(file, data); err != nil {
		return nil, fmt.Errorf("read snapshot: %w", err)
	}
	var extra [1]byte
	if n, err := file.Read(extra[:]); n != 0 || err != io.EOF {
		return nil, fmt.Errorf("snapshot changed while reading")
	}
	if sha256.Sum256(data) != [sha256.Size]byte(expected) {
		return nil, fmt.Errorf("snapshot SHA-256 mismatch")
	}
	return data, nil
}
