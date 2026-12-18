package warmup_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/warmup"
)

func TestFetchPartitionRetriesCorruptDownloadAndReusesVerifiedFile(t *testing.T) {
	manifest, data := downloadFixture(t)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/dump/manifest.json":
			_ = json.NewEncoder(w).Encode(manifest)
		case "/dump/partition-001.snapshot":
			if requests.Add(1) == 1 {
				corrupt := bytes.Clone(data)
				corrupt[0] ^= 0xff
				_, _ = w.Write(corrupt)
				return
			}
			_, _ = w.Write(data)
		default:
			t.Errorf("unexpected object request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	dir := t.TempDir()
	url := server.URL + "/dump/manifest.json"
	for i := 0; i < 2; i++ {
		if i == 1 {
			server.Close()
		}
		got, entry, err := warmup.FetchPartition(t.Context(), url, manifest.Generation, 1, dir)
		if err != nil {
			t.Fatal(err)
		}
		if got.Generation != manifest.Generation || entry != manifest.Partitions[1] {
			t.Fatalf("fetched generation %q and entry %+v", got.Generation, entry)
		}
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("partition requests = %d, want the failed download and its retry", got)
	}
	bytes, err := os.ReadFile(filepath.Join(dir, manifest.Partitions[1].File))
	if err != nil || string(bytes) != string(data) {
		t.Fatalf("staged checkpoint = %q, err = %v", bytes, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("staging directory should contain only the manifest and verified checkpoint, entries = %v, err = %v", entries, err)
	}
}

func TestFetchPartitionRejectsUnexpectedGenerationBeforeDownload(t *testing.T) {
	manifest, _ := downloadFixture(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/manifest.json" {
			t.Errorf("downloaded %s from an unexpected generation", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(manifest)
	}))
	t.Cleanup(server.Close)

	dir := t.TempDir()
	_, _, err := warmup.FetchPartition(t.Context(), server.URL+"/manifest.json", strings.Repeat("0", 64), 0, dir)
	if err == nil {
		t.Fatal("accepted the wrong manifest generation")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("unexpected staged files: %v, err = %v", entries, err)
	}
}

func downloadFixture(t *testing.T) (warmup.Manifest, []byte) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "bundle")
	const row = "{\"key\":\"a\",\"data\":\"eA==\"}\n"
	manifest, _, err := warmup.BuildBundle(t.Context(), strings.NewReader(row), dir, 2, store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, manifest.Partitions[1].File))
	if err != nil {
		t.Fatal(err)
	}
	return manifest, data
}
