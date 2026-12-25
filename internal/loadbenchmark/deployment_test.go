package loadbenchmark

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestManagedDeploymentReceiptAndObservedConfiguration(t *testing.T) {
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.ConfigureProfileCount("100000"); err != nil {
		t.Fatal(err)
	}
	fixture := DeploymentReceipt{ReceiptID: strings.Repeat("a", 32), SourceRevision: strings.Repeat("b", 40), Requested: DeploymentConfiguration{Regions: 1, Partitions: 2, Replicas: 3, Gateways: 1, ProfileCount: 100000, SharedBuffersMB: 64}}
	raw, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.ConfigureDeployment(string(raw)); err != nil {
		t.Fatal(err)
	}
	d := svc.deployment
	if d == nil || *d != fixture {
		t.Fatalf("receipt changed: %+v", d)
	}
	if err = d.verifyDatabase(DatabaseConfig{ProfileCount: 100000, SharedBuffersBytes: 64 * 1024 * 1024}); err != nil {
		t.Fatal(err)
	}
	if err = d.verifyDatabase(DatabaseConfig{ProfileCount: 100000, SharedBuffersBytes: 128 * 1024 * 1024}); err == nil {
		t.Fatal("mismatched buffers accepted")
	}
	p := PartitionStatus{Replicas: make([]ReplicaStatus, 3)}
	topology := Topology{Ready: true, PartitionCount: 2, Regions: []RegionStatus{{ID: "a", Gateways: make([]GatewayStatus, 1), Partitions: []PartitionStatus{p, p}}}}
	if err = d.verifyTopology(&topology); err != nil {
		t.Fatal(err)
	}
	topology.Regions[0].Partitions[1].Replicas = topology.Regions[0].Partitions[1].Replicas[:2]
	if err = d.verifyTopology(&topology); err == nil {
		t.Fatal("mismatched replica count accepted")
	}
	if err = d.verifyTopology(nil); err == nil {
		t.Fatal("missing topology accepted")
	}
	for _, invalid := range []string{strings.Replace(string(raw), "\"source_dirty\":false,", "", 1), strings.Replace(string(raw), "100000", "10000", 1), strings.Replace(string(raw), "\"gateways\":1", "\"gateways\":99", 1), string(raw) + "{}"} {
		if err = svc.ConfigureDeployment(invalid); err == nil {
			t.Fatalf("invalid receipt accepted: %s", invalid)
		}
	}
	legacy := Run{State: "done"}
	old, err := json.Marshal(legacy)
	if err != nil || strings.Contains(string(old), "deployment") {
		t.Fatalf("legacy record changed: %s", old)
	}
	recorded := Run{State: "done", Deployment: d}
	data, err := json.Marshal(recorded)
	if err != nil {
		t.Fatal(err)
	}
	var result Run
	if err = json.Unmarshal(data, &result); err != nil || result.Deployment == nil || *result.Deployment != fixture {
		t.Fatalf("receipt not round-tripped: %+v %v", result.Deployment, err)
	}
}
