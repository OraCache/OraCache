package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/OraCache/oracache/internal/warmup"
)

func TestSnapshotCLIStagesOnlyTheRequestedPartition(t *testing.T) {
	dir := t.TempDir()
	dump := filepath.Join(dir, "dump.ndjson")
	if err := os.WriteFile(dump, []byte("{\"key\":\"seed\",\"data\":\"eA==\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(dir, "bundle")
	var output bytes.Buffer
	if err := run(t.Context(), []string{"-mode=snapshot", "-file=" + dump, "-output-dir=" + bundle, "-partitions=2"}, &output, t.Output()); err != nil {
		t.Fatal(err)
	}
	var built result
	if err := json.Unmarshal(output.Bytes(), &built); err != nil || built.PartitionCount != 2 || built.Generation == "" {
		t.Fatalf("build report = %s, err = %v", output.String(), err)
	}

	httpRoot := http.Dir(bundle)
	source := httptest.NewServer(http.FileServer(httpRoot))
	t.Cleanup(source.Close)
	staged := filepath.Join(dir, "staged")
	output.Reset()
	if err := run(t.Context(), []string{"-mode=fetch", "-manifest-url=" + source.URL + "/manifest.json",
		"-generation=" + built.Generation, "-output-dir=" + staged, "-partition=1"}, &output, t.Output()); err != nil {
		t.Fatal(err)
	}
	manifest, err := warmup.ReadManifest(filepath.Join(staged, warmup.ManifestFilename))
	if err != nil || manifest.Generation != built.Generation {
		t.Fatalf("staged generation = %q, err = %v", manifest.Generation, err)
	}
	entries, err := os.ReadDir(staged)
	if err != nil || len(entries) != 2 || entries[1].Name() != manifest.Partitions[1].File {
		t.Fatalf("staged files = %v, err = %v", entries, err)
	}
}
