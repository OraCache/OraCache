package loadbenchmark

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestPulseAndLegacyJournalRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.json")
	svc := journalService(t, path)
	legacy := terminalJournalRun(1)
	mixed := terminalJournalRun(2)
	mixed.Settings.Pulse = &PulseSettings{WriteRPS: 20, Auto: true}
	mixed.Results[0] = Result{
		Mode: "direct", Requests: 80, Success: 79, Errors: 1, DBSelects: 60, PGSelects: 60,
		Pulse: &PulseResult{PulseWindow: PulseWindow{
			Read:  PulseOp{Sent: 60, Success: 59, Errors: 1, Capacity: 15},
			Write: PulseOp{Sent: 20, Success: 20, Late: 5},
			Ops:   PulseCounts{Select: 60, Update: 20}, Missing: 1,
		}, Limit: 256, Peak: 23, Verified: 0},
	}
	mixed.State = "error"
	mixed.Series[0].Partial = true
	mixed.Series[0].Windows[0].Pulse = &mixed.Results[0].Pulse.PulseWindow
	mixed.Series[0].Windows[0].Completed = 80
	mixed.Series[0].Windows[0].Success = 79
	mixed.Series[0].Windows[0].Errors = 1
	for _, r := range []Run{legacy, mixed} {
		svc.run = r
		svc.rememberRunLocked()
	}
	restart := journalService(t, path)
	summary := restart.runHistory()
	if len(summary) != 2 || summary[0].ID != mixed.ID || len(summary[0].Series) != 0 || !reflect.DeepEqual(summary[0].Results[0].Pulse, mixed.Results[0].Pulse) {
		t.Fatalf("summary lost Pulse observations: %+v", summary)
	}
	for _, want := range []Run{legacy, mixed} {
		got, ok := restart.archivedRun(want.ID)
		if !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("journal modified run %s: %+v", want.ID, got)
		}
	}
}
