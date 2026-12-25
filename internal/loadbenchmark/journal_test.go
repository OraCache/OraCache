package loadbenchmark

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func terminalJournalRun(n int) Run {
	return Run{
		ID: fmt.Sprintf("%032x", n), State: "done", Phase: "done", StartedAt: "2026-12-24T00:00:00Z", FinishedAt: "2026-12-24T00:00:01Z",
		Settings: Settings{Scenario: "read", Requests: 100, Concurrency: 1, RPS: 100, RateMode: rateFixed, Seed: 42, View: "basic", AccessPattern: patternHot},
		Total:    100, Completed: 100, Results: []Result{{Mode: "direct", Requests: 100, Success: 100, PGSelects: 100}},
		Series: []PhaseSeries{{Mode: "direct", IntervalMS: 1000, Windows: []PhaseWindow{{StartMS: 0, EndMS: 1000, Completed: 100, Success: 100, RPS: 100}}}},
	}
}

func journalService(t *testing.T, path string) *Service {
	t.Helper()
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ConfigureJournal(path); err != nil {
		t.Fatal(err)
	}
	return svc
}

func TestJournalPersistsBoundedExactHistoryAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.json")
	svc := journalService(t, path)
	if status := svc.journalStorageStatus(); !status.Persistent || status.SavedRuns != 0 || status.Error != "" {
		t.Fatalf("initial: %+v", status)
	}
	for n := 1; n <= maxRunHistory+2; n++ {
		svc.run = terminalJournalRun(n)
		svc.rememberRunLocked()
	}
	if status := svc.journalStorageStatus(); status.SavedRuns != maxRunHistory || status.Error != "" {
		t.Fatalf("persisted: %+v", status)
	}
	restarted := journalService(t, path)
	if restarted.current().State != "idle" {
		t.Fatal("past run treated as current after restart")
	}
	if len(restarted.runHistory()) != maxRunHistory {
		t.Fatal("history length")
	}
	if _, ok := restarted.archivedRun(terminalJournalRun(1).ID); ok {
		t.Fatal("evicted run persisted")
	}
	for n := 3; n <= maxRunHistory+2; n++ {
		expected := terminalJournalRun(n)
		actual, ok := restarted.archivedRun(expected.ID)
		if !ok || !reflect.DeepEqual(actual, expected) {
			t.Fatalf("run changed on reload: %+v", actual)
		}
	}
	if restarted.runHistory()[0].ID != terminalJournalRun(maxRunHistory+2).ID {
		t.Fatal("incorrect journal order")
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("journal mode: %v %v", info, err)
	}
}

func TestInvalidJournalPreservedWithoutOverwrite(t *testing.T) {
	valid := terminalJournalRun(1)
	active := valid
	active.State = "running"
	badDate := valid
	badDate.FinishedAt = ""
	for name, doc := range map[string]journalDocument{
		"version": {Version: 2, Runs: []Run{valid}}, "duplicate": {Version: 1, Runs: []Run{valid, valid}},
		"active": {Version: 1, Runs: []Run{active}}, "bad_time": {Version: 1, Runs: []Run{badDate}},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "runs.json")
			data, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			svc, err := New("http://localhost:8080")
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.ConfigureJournal(path); err == nil {
				t.Fatal("invalid journal accepted")
			}
			got, err := os.ReadFile(path)
			if err != nil || string(got) != string(data) {
				t.Fatal("invalid file changed")
			}
		})
	}
	path := filepath.Join(t.TempDir(), "runs.json")
	malformed := []byte(`{"version":1,"runs":[],"unknown":true}`)
	if err := os.WriteFile(path, malformed, 0600); err != nil {
		t.Fatal(err)
	}
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ConfigureJournal(path); err == nil || !strings.Contains(err.Error(), "kept unchanged") {
		t.Fatalf("unexpected: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(malformed) {
		t.Fatal("malformed file changed")
	}
}

func TestJournalDiskFailureDoesNotAlterMeasurementAndRecovers(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "journal")
	saved := filepath.Join(root, "backup")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "runs.json")
	svc := journalService(t, path)
	svc.run = terminalJournalRun(1)
	svc.rememberRunLocked()
	if err := os.Rename(dir, saved); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	svc.run = terminalJournalRun(2)
	svc.rememberRunLocked()
	if current := svc.current(); current.State != "done" || current.Error != "" {
		t.Fatalf("measurement changed: %+v", current)
	}
	if status := svc.journalStorageStatus(); status.SavedRuns != 1 || status.Error != "journal_write_failed" {
		t.Fatalf("storage failure hidden: %+v", status)
	}
	if len(svc.runHistory()) != 2 {
		t.Fatal("in-memory history lost")
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(saved, dir); err != nil {
		t.Fatal(err)
	}
	svc.run = terminalJournalRun(3)
	svc.rememberRunLocked()
	restarted := journalService(t, path)
	if status := restarted.journalStorageStatus(); status.SavedRuns != 3 || status.Error != "" {
		t.Fatalf("recovery failed: %+v", status)
	}
}

func TestJournalConfigurationHasNoLateFileSideEffect(t *testing.T) {
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	svc.run = terminalJournalRun(1)
	path := filepath.Join(t.TempDir(), "runs.json")
	if err := svc.ConfigureJournal(path); err == nil {
		t.Fatal("late journal accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("startup-only configuration wrote a file")
	}
}

func TestJournalRetainsEightThousandWriteTraces(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.json")
	svc := journalService(t, path)
	for n := 1; n <= maxRunHistory; n++ {
		run := terminalJournalRun(n)
		run.Settings.Scenario = "replication"
		run.Settings.Requests = maxReplicationRequests
		run.Completed, run.Total = maxReplicationRequests, maxReplicationRequests
		run.Results, run.Series = nil, nil
		// Maximum local demo node count: four regions, one shard, RF=3,
		// two gateways per region. Retain both topology snapshots.
		topology := &Topology{Ready: true, Revision: 1, PartitionCount: 1, RoutingMode: routingFixed}
		for region := 0; region < 4; region++ {
			regionID := fmt.Sprint(region) + strings.Repeat("r", maxEvidenceIDJSONBytes-3)
			role := "slave"
			if region == 0 {
				role = "master"
			}
			entry := RegionStatus{ID: regionID, Role: role}
			for gateway := 0; gateway < 2; gateway++ {
				entry.Gateways = append(entry.Gateways, GatewayStatus{ID: fmt.Sprint(gateway) + strings.Repeat("g", 158), Address: "127.0.0.1:12345", Ready: true})
			}
			part := PartitionStatus{ID: 0, GroupID: strings.Repeat("p", 158)}
			for replica := 0; replica < 3; replica++ {
				id := fmt.Sprint(replica) + strings.Repeat("n", 157)
				nodeRole := "follower"
				if replica == 0 {
					part.Leader = id
					nodeRole = "leader"
				}
				part.Replicas = append(part.Replicas, ReplicaStatus{ID: id, Role: nodeRole, Ready: true, Address: "127.0.0.1:12345"})
			}
			entry.Partitions = append(entry.Partitions, part)
			topology.Regions = append(topology.Regions, entry)
		}
		run.Topology, run.TopologyEnd = topology, topology
		for i := 1; i <= maxReplicationRequests; i++ {
			latency := 1.2345678901234567
			partition := uint32(i % 4)
			w := WriteObservation{Number: i, PartitionID: &partition, AckOK: true, AckMS: &latency, AckInstance: strings.Repeat("a", maxEvidenceIDJSONBytes-2), AckRevision: "18446744073709551615"}
			for j := 1; j <= 3; j++ {
				w.Deliveries = append(w.Deliveries, DeliveryObservation{Region: fmt.Sprintf("%d", j) + strings.Repeat("r", maxEvidenceIDJSONBytes-3), State: deliveryConfirmed, ObservedMS: &latency, Instance: strings.Repeat("b", maxEvidenceIDJSONBytes-2), Revision: "18446744073709551615", ProbeAttempts: 250})
			}
			run.WriteObservations = append(run.WriteObservations, w)
		}
		data, err := json.Marshal(run)
		if err != nil || len(data) >= 2<<20 {
			t.Fatalf("single demo record exceeds console limit: %d / %v", len(data), err)
		}
		svc.run = run
		svc.rememberRunLocked()
		if status := svc.journalStorageStatus(); status.Error != "" || status.SavedRuns != n {
			t.Fatalf("journal status %+v", status)
		}
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() >= maxJournalBytes {
		t.Fatalf("journal exceeds bound: %v / %v", info, err)
	}
	restarted := journalService(t, path)
	for n := 1; n <= maxRunHistory; n++ {
		run, ok := restarted.archivedRun(terminalJournalRun(n).ID)
		if !ok || len(run.WriteObservations) != maxReplicationRequests || run.WriteObservations[999].Number != 1000 {
			t.Fatal("full trace lost on restart")
		}
	}
	t.Logf("eight full replication traces consume %d bytes", info.Size())
}
