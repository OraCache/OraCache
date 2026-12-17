//go:build e2e && chaos

package e2e

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestChaosGherkinCatalog(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fs := token.NewFileSet()
	names := map[string]bool{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fs, entry.Name(), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if ok && fn.Recv == nil {
				names[fn.Name.Name] = true
			}
		}
	}
	suite := func(mode string) map[string]bool {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "bash", "run-chaos.sh", "--list")
		cmd.Env = append(os.Environ(), "CHAOS_SUITE="+mode, "CHAOS_SCENARIO=")
		b, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("Gherkin suite %s: %v\n%s", mode, err, b)
		}
		results := map[string]bool{}
		for _, name := range strings.Fields(string(b)) {
			if !names[name] || results[name] {
				t.Errorf("unknown or duplicate Go test %s in %s", name, mode)
			}
			results[name] = true
		}
		return results
	}
	pr, full := suite("pr"), suite("full")
	for name := range pr {
		if !full[name] {
			t.Error(fmt.Errorf("%s missing from full", name))
		}
	}
	if len(pr) == 0 || len(full) <= len(pr) || !full["TestChaosReplicationPacketLoss"] || !pr["TestChaosIndependentSlaveRecovery"] {
		t.Fatalf("wrong scenario selection: PR=%d full=%d", len(pr), len(full))
	}
}
