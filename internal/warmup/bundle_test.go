package warmup

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
)

func TestBuildBundleCreatesCheckpointPerPartition(t *testing.T) {
	const count = 4
	keys := make(map[uint32][]string)
	var dump strings.Builder
	for i := 0; len(keys[0]) < 2 || len(keys[2]) < 1; i++ {
		key := fmt.Sprintf("key-%d", i)
		id := partition.Of(key, count)
		if (id == 0 && len(keys[id]) < 2) || (id == 2 && len(keys[id]) == 0) {
			keys[id] = append(keys[id], key)
			fmt.Fprintf(&dump, "{\"key\":%q,\"data\":\"eA==\"}\n", key)
		}
	}
	output := filepath.Join(t.TempDir(), "bundle")
	cfg := store.Config{MaxVersions: 1}

	manifest, stats, err := BuildBundle(t.Context(), strings.NewReader(dump.String()), output, count, cfg)

	if err != nil {
		t.Fatal(err)
	}
	if stats.Rows != 3 || stats.PayloadBytes != 3 || manifest.Rows != 3 || manifest.Generation == "" {
		t.Fatalf("manifest=%+v stats=%+v", manifest, stats)
	}
	manifestFile, err := os.Open(filepath.Join(output, ManifestFilename))
	if err != nil {
		t.Fatal(err)
	}
	defer manifestFile.Close()
	decoded, err := DecodeManifest(manifestFile)
	if err != nil || !reflect.DeepEqual(decoded, manifest) {
		t.Fatalf("decoded manifest=%+v err=%v", decoded, err)
	}
	entries, err := os.ReadDir(output)
	if err != nil || len(entries) != count+1 {
		t.Fatalf("bundle files=%v err=%v", entries, err)
	}
	for i, item := range decoded.Partitions {
		id := uint32(i)
		if item.PartitionID != id || item.File != fmt.Sprintf("partition-%03d.snapshot", id) || item.Rows != int64(len(keys[id])) {
			t.Fatalf("manifest partition=%+v", item)
		}
		checkpoint, err := os.ReadFile(filepath.Join(output, item.File))
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(checkpoint)
		if item.Size != int64(len(checkpoint)) || item.SHA256 != hex.EncodeToString(digest[:]) {
			t.Fatalf("wrong size or SHA-256 for partition %d", id)
		}
		dst, err := store.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.RestorePartition(checkpoint, id, count, item.Rows); err != nil {
			t.Fatal(err)
		}
		for i, key := range keys[id] {
			if result := dst.Peek(key, 0); result.Status != store.GetHit || result.Version.Rev != uint64(i+1) || string(result.Version.Data) != "x" {
				t.Fatalf("partition %d: unexpected result %+v", id, result)
			}
		}
	}
}

func TestBuildBundleLeavesNoPublishedDataOnDuplicate(t *testing.T) {
	dir := t.TempDir()
	output := filepath.Join(dir, "bundle")
	const row = "{\"key\":\"a\",\"data\":\"eA==\"}\n"

	_, _, err := BuildBundle(t.Context(), strings.NewReader(row+row), output, 2, store.Config{})

	if err == nil {
		t.Fatal("expected duplicate key rejection")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("published data or leftover files=%v err=%v", entries, err)
	}
}

func TestDecodeManifestRejectsCheckpointDigestChangedUnderSameGeneration(t *testing.T) {
	output := filepath.Join(t.TempDir(), "bundle")
	const row = "{\"key\":\"a\",\"data\":\"eA==\"}\n"
	manifest, _, err := BuildBundle(t.Context(), strings.NewReader(row), output, 1, store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	manifest.Partitions[0].SHA256 = strings.Repeat("0", 64)
	metadata, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := DecodeManifest(strings.NewReader(string(metadata))); err == nil {
		t.Fatal("accepted a different checkpoint digest under the same generation")
	}
}

func TestBuildBundleUsesNewGenerationForIdenticalData(t *testing.T) {
	dir := t.TempDir()
	const row = "{\"key\":\"a\",\"data\":\"eA==\"}\n"
	first, _, err := BuildBundle(t.Context(), strings.NewReader(row), filepath.Join(dir, "first"), 1, store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := BuildBundle(t.Context(), strings.NewReader(row), filepath.Join(dir, "second"), 1, store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation == second.Generation || !reflect.DeepEqual(first.Partitions, second.Partitions) {
		t.Fatal("identical checkpoints must get a new generation for a new build")
	}
}

func TestDecodeManifestRejectsInvalidLayout(t *testing.T) {
	cases := map[string]func(*Manifest){
		"unsafe name":       func(m *Manifest) { m.Partitions[0].File = "../partition-000.snapshot" },
		"duplicate ID":      func(m *Manifest) { m.Partitions[1].PartitionID = 0 },
		"missing partition": func(m *Manifest) { m.Partitions = m.Partitions[:1] },
		"invalid digest":    func(m *Manifest) { m.Partitions[1].SHA256 = strings.Repeat("z", 64) },
		"empty file":        func(m *Manifest) { m.Partitions[1].Size = 0 },
		"bad total":         func(m *Manifest) { m.Rows++ },
		"unsafe nonce":      func(m *Manifest) { m.Nonce = "a/b" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			manifest := Manifest{Version: 1, Nonce: "example", PartitionCount: 2, Rows: 1, Partitions: []PartitionSnapshot{
				{PartitionID: 0, File: "partition-000.snapshot", Size: 1, SHA256: strings.Repeat("a", 64), Rows: 1},
				{PartitionID: 1, File: "partition-001.snapshot", Size: 1, SHA256: strings.Repeat("b", 64)},
			}}
			mutate(&manifest)
			var err error
			manifest.Generation, err = manifest.contentGeneration()
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}

			if _, err := DecodeManifest(strings.NewReader(string(data))); err == nil {
				t.Fatal("expected invalid manifest rejection")
			}
		})
	}
}
