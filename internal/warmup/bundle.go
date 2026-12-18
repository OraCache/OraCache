package warmup

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
)

const (
	// ManifestFilename identifies a complete cold-bootstrap bundle.
	ManifestFilename = "manifest.json"
	// MaxManifestBytes bounds the metadata read before fetching a snapshot.
	MaxManifestBytes = 64 << 10

	manifestVersion   = 1
	spoolBufferBytes  = 64 << 10
	snapshotFileLimit = shardraft.DefaultMaxWireBytes - SnapshotEnvelopeReserve
)

// Manifest describes one immutable cold-bootstrap generation. Version 1 uses
// xxhash64(key) modulo PartitionCount and the Store checkpoint format.
type Manifest struct {
	Version        int                 `json:"version"`
	Generation     string              `json:"generation"`
	Nonce          string              `json:"nonce"`
	PartitionCount uint32              `json:"partition_count"`
	Rows           int64               `json:"rows"`
	Partitions     []PartitionSnapshot `json:"partitions"`
}

// PartitionSnapshot names the complete checkpoint for one Partition. A
// partition with no rows still has a nonempty file containing an empty Store.
type PartitionSnapshot struct {
	PartitionID uint32 `json:"partition_id"`
	File        string `json:"file"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	Rows        int64  `json:"rows"`
}

// DecodeManifest reads and validates the bounded manifest before its files may
// be trusted as snapshot sources.
func DecodeManifest(in io.Reader) (Manifest, error) {
	data, err := io.ReadAll(io.LimitReader(in, MaxManifestBytes+1))
	if err != nil {
		return Manifest{}, fmt.Errorf("read snapshot manifest: %w", err)
	}
	if len(data) > MaxManifestBytes {
		return Manifest{}, fmt.Errorf("snapshot manifest exceeds %d bytes", MaxManifestBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var m Manifest
	if err := decoder.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("decode snapshot manifest: %w", err)
	}
	if rest := bytes.TrimSpace(data[decoder.InputOffset():]); len(rest) != 0 {
		return Manifest{}, fmt.Errorf("snapshot manifest has trailing data")
	}
	if err := m.validate(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func (m Manifest) validate() error {
	if m.Version != manifestVersion || !validNonce(m.Nonce) {
		return fmt.Errorf("snapshot manifest has an unsupported version or invalid nonce")
	}
	if m.PartitionCount == 0 || m.PartitionCount > partition.DefaultCount || len(m.Partitions) != int(m.PartitionCount) || m.Rows <= 0 {
		return fmt.Errorf("snapshot manifest has an invalid partition or row count")
	}
	var rows int64
	for i, p := range m.Partitions {
		if p.PartitionID != uint32(i) || p.File != partitionFilename(p.PartitionID) {
			return fmt.Errorf("snapshot manifest entry %d has a noncanonical partition ID or filename", i)
		}
		if p.Size <= 0 || p.Size > snapshotFileLimit || p.Rows < 0 || p.Rows > m.Rows-rows {
			return fmt.Errorf("snapshot manifest entry %d has an invalid size or row count", i)
		}
		digest, err := hex.DecodeString(p.SHA256)
		if err != nil || len(digest) != sha256.Size {
			return fmt.Errorf("snapshot manifest entry %d has an invalid SHA-256", i)
		}
		rows += p.Rows
	}
	if rows != m.Rows {
		return fmt.Errorf("snapshot manifest row count does not match its partitions")
	}
	generation, err := m.contentGeneration()
	if err != nil {
		return err
	}
	if m.Generation != generation {
		return fmt.Errorf("snapshot manifest generation does not match its contents")
	}
	return nil
}

func validNonce(nonce string) bool {
	if len(nonce) == 0 || len(nonce) > 64 {
		return false
	}
	for _, c := range nonce {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// contentGeneration hashes the versioned fields in struct order, independent
// of the JSON whitespace used when publishing the manifest.
func (m Manifest) contentGeneration() (string, error) {
	m.Generation = ""
	data, err := json.Marshal(m)
	if err != nil {
		return "", fmt.Errorf("encode manifest for generation: %w", err)
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

func partitionFilename(id uint32) string {
	return fmt.Sprintf("partition-%03d.snapshot", id)
}

// BuildBundle partitions a single NDJSON stream onto disk, builds one Store at
// a time and publishes the complete bundle by renaming it to a new directory.
func BuildBundle(ctx context.Context, in io.Reader, outputDir string, partitions uint32, cfg store.Config) (Manifest, Stats, error) {
	var stats Stats
	if partitions == 0 || partitions > partition.DefaultCount || outputDir == "" {
		return Manifest{}, stats, fmt.Errorf("bundle needs a new output directory and 1 to %d partitions", partition.DefaultCount)
	}
	if err := ctx.Err(); err != nil {
		return Manifest{}, stats, err
	}
	outputDir = filepath.Clean(outputDir)
	if _, err := os.Lstat(outputDir); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return Manifest{}, stats, fmt.Errorf("inspect bundle destination: %w", err)
		}
		return Manifest{}, stats, fmt.Errorf("bundle destination already exists: %w", os.ErrExist)
	}
	dst, err := store.New(cfg)
	if err != nil {
		return Manifest{}, stats, err
	}
	cfg = dst.Config()
	stage, err := os.MkdirTemp(filepath.Dir(outputDir), ".oracache-warmup-")
	if err != nil {
		return Manifest{}, stats, fmt.Errorf("stage snapshot bundle: %w", err)
	}
	defer os.RemoveAll(stage)
	spool := filepath.Join(stage, "spool")
	if err := os.Mkdir(spool, 0o700); err != nil {
		return Manifest{}, stats, fmt.Errorf("stage partition inputs: %w", err)
	}
	stats, err = spoolDump(ctx, in, spool, partitions, cfg.MaxValueBytes)
	if err != nil {
		return Manifest{}, stats, err
	}
	if stats.Rows == 0 {
		return Manifest{}, stats, fmt.Errorf("dump contains no records")
	}

	manifest := Manifest{
		Version: manifestVersion, Nonce: rand.Text(), PartitionCount: partitions,
		Rows: stats.Rows, Partitions: make([]PartitionSnapshot, 0, partitions),
	}
	for id := range partitions {
		entry, err := buildPartitionSnapshot(ctx, spool, stage, id, cfg)
		if err != nil {
			return Manifest{}, stats, fmt.Errorf("partition %d: %w", id, err)
		}
		manifest.Partitions = append(manifest.Partitions, entry)
	}
	if err := os.Remove(spool); err != nil {
		return Manifest{}, stats, fmt.Errorf("remove partition spool directory: %w", err)
	}
	manifest.Generation, err = manifest.contentGeneration()
	if err != nil {
		return Manifest{}, stats, err
	}
	if err := manifest.validate(); err != nil {
		return Manifest{}, stats, err
	}
	metadata, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return Manifest{}, stats, fmt.Errorf("encode snapshot manifest: %w", err)
	}
	if err := os.WriteFile(filepath.Join(stage, ManifestFilename), metadata, 0o600); err != nil {
		return Manifest{}, stats, fmt.Errorf("write snapshot manifest: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return Manifest{}, stats, err
	}
	if err := os.Rename(stage, outputDir); err != nil {
		return Manifest{}, stats, fmt.Errorf("publish snapshot bundle: %w", err)
	}
	return manifest, stats, nil
}

func spoolDump(ctx context.Context, in io.Reader, dir string, partitions uint32, maxValueBytes int) (Stats, error) {
	var stats Stats
	files := make([]*os.File, partitions)
	writers := make([]*bufio.Writer, partitions)
	defer func() {
		for _, file := range files {
			if file != nil {
				// The unpublished spool is discarded after an error.
				_ = file.Close()
			}
		}
	}()
	for id := range partitions {
		file, err := os.OpenFile(filepath.Join(dir, partitionFilename(id)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return stats, fmt.Errorf("create partition %d input: %w", id, err)
		}
		files[id] = file
		writers[id] = bufio.NewWriterSize(file, spoolBufferBytes)
	}
	err := scanRaw(in, maxValueBytes, func(line int64, row record, raw []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := partition.Of(row.Key, partitions)
		writer := writers[id]
		if _, err := writer.Write(raw); err != nil {
			return fmt.Errorf("spool line %d for partition %d: %w", line, id, err)
		}
		if err := writer.WriteByte('\n'); err != nil {
			return fmt.Errorf("spool line %d for partition %d: %w", line, id, err)
		}
		stats.Rows++
		stats.PayloadBytes += int64(len(row.Data))
		return nil
	})
	if err != nil {
		return stats, err
	}
	for id, file := range files {
		if err := writers[id].Flush(); err != nil {
			return stats, fmt.Errorf("flush partition %d input: %w", id, err)
		}
		files[id] = nil
		if err := file.Close(); err != nil {
			return stats, fmt.Errorf("close partition %d input: %w", id, err)
		}
	}
	return stats, nil
}

func buildPartitionSnapshot(ctx context.Context, spool, out string, id uint32, cfg store.Config) (PartitionSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return PartitionSnapshot{}, err
	}
	name := partitionFilename(id)
	path := filepath.Join(spool, name)
	in, err := os.Open(path)
	if err != nil {
		return PartitionSnapshot{}, fmt.Errorf("open partition input: %w", err)
	}
	dst, stats, buildErr := snapshotStore(ctx, in, cfg)
	closeErr := in.Close()
	if buildErr != nil || closeErr != nil {
		return PartitionSnapshot{}, fmt.Errorf("read partition input: %w", errors.Join(buildErr, closeErr))
	}
	if err := os.Remove(path); err != nil {
		return PartitionSnapshot{}, fmt.Errorf("remove partition input: %w", err)
	}
	file, err := os.OpenFile(filepath.Join(out, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return PartitionSnapshot{}, fmt.Errorf("create partition checkpoint: %w", err)
	}
	digest := sha256.New()
	output := &checkpointWriter{ctx: ctx, target: io.MultiWriter(file, digest)}
	writer := bufio.NewWriterSize(output, spoolBufferBytes)
	writeErr := dst.WriteCheckpoint(writer)
	if writeErr == nil {
		writeErr = writer.Flush()
	}
	closeErr = file.Close()
	if writeErr != nil || closeErr != nil {
		return PartitionSnapshot{}, fmt.Errorf("write partition checkpoint: %w", errors.Join(writeErr, closeErr))
	}
	return PartitionSnapshot{PartitionID: id, File: name, Size: output.written, SHA256: hex.EncodeToString(digest.Sum(nil)), Rows: stats.Rows}, nil
}

type checkpointWriter struct {
	ctx     context.Context
	target  io.Writer
	written int64
}

func (w *checkpointWriter) Write(data []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(data)) > snapshotFileLimit-w.written {
		return 0, fmt.Errorf("snapshot exceeds the default Raft wire limit")
	}
	n, err := w.target.Write(data)
	w.written += int64(n)
	return n, err
}
