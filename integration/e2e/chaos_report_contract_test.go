//go:build e2e && chaos

package e2e

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestChaosReportRecordsOrderedPhasesAndCounts(t *testing.T) {
	out := filepath.Join(t.TempDir(), "report.json")
	if ok := t.Run("scenario", func(t *testing.T) {
		t.Setenv("ORACACHE_CHAOS_REPORT", out)
		r := newChaosReport(t, "trial")
		t.Cleanup(func() {
			r.cleanupStarted()
			r.phase("cleanup_verified")
		})
		r.phase("ready")
		r.phase("fault_paused")
		r.measure("matched", 3)
	}); !ok {
		t.Fatal("scenario failed")
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var report chaosReport
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if report.SchemaVersion != 1 || report.Status != "pass" || report.Scenario != t.Name()+"/scenario" ||
		report.Slug != "trial" || report.StartedAt.IsZero() || report.SetupMS == nil ||
		report.ScenarioMS == nil || report.CleanupMS == nil || report.Measurements["matched"] != float64(3) {
		t.Fatalf("invalid report: %s", raw)
	}
	got := make([]string, 0, len(report.Phases))
	var prev int64
	for _, p := range report.Phases {
		if p.OffsetMS < prev || p.OffsetMS > report.DurationMS {
			t.Fatalf("event timestamp out of order: %+v", p)
		}
		prev = p.OffsetMS
		got = append(got, p.Name)
	}
	want := []string{"started", "ready", "fault_paused", "cleanup", "cleanup_verified"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("phases: got %v, want %v", got, want)
	}
	left, err := filepath.Glob(filepath.Join(filepath.Dir(out), ".chaos-report-*"))
	if err != nil || len(left) != 0 {
		t.Fatalf("atomic write left temporary artifacts: %v, %v", left, err)
	}
}
