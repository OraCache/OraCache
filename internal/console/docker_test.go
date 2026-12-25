package console

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"slices"
	"testing"
)

func TestDecodeDockerStreams(t *testing.T) {
	var framed bytes.Buffer
	for i, message := range []string{"normal\n", "error\n"} {
		header := [8]byte{byte(i + 1)}
		binary.BigEndian.PutUint32(header[4:], uint32(len(message)))
		framed.Write(header[:])
		framed.WriteString(message)
	}
	logs := dockerLogs(framed.Bytes(), false)
	if len(logs) != 2 || logs[0].Stream != "stdout" || logs[1].Stream != "stderr" || logs[1].Text != "error\n" {
		t.Fatalf("unexpected logs: %+v", logs)
	}
}

func TestStorageTemplateIncludesConfirmedPeersAndInheritedSettings(t *testing.T) {
	d := dockerProvider{cfg: DockerConfig{Project: "project", Network: "project_default"}}
	node := nodeTemplate{Node: "a-4", Region: "region-a", Peer: "4", Group: sourceGroup, Operation: "operate-0001", MemoryMiB: 384, CPUMilli: 500}
	var settings storageStatus
	settings.Store.MaxBytes = 100663296
	settings.Store.MaxVersions = 3
	settings.Replication = storageReplication{TargetRegions: []string{"region-b", "region-c"}, OutboxLimit: 120, ReadLagLimit: 60, OutboxBytesLimit: 4 << 20}
	tmpl := d.nodePayload(node, "sha256:approved", "network-id", []seedPeer{{Node: "a-1", Peer: "1"}}, settings)
	command, ok := tmpl["Cmd"].([]string)
	if !ok {
		t.Fatal("missing Storage Node command")
	}
	for _, want := range []string{"--join", "--peer=1,a-1,a-1:28091,http://a-1:28191/raft", "--max-bytes=100663296", "--max-versions=3", "--replication-outbox-limit=120", "--replication-outbox-bytes-limit=4194304", "--replication-read-lag-limit=60", "--replication-target-region=region-b", "--replication-target-region=region-c"} {
		if !slices.Contains(command, want) {
			t.Fatalf("template missing %q", want)
		}
	}
}

// Regression: the real modern Storage Node status contains TargetRegions,
// including both slave regions. A learner with only one destination must not
// attach or be provisioned as if it matched the source group.
func TestStorageReplicationStatusRequiresFullNormalizedConfiguration(t *testing.T) {
	var status storageStatus
	if err := json.Unmarshal([]byte(`{"Replication":{"TargetRegions":["region-b","region-c"],"SourceRegion":"","SourceGroupID":"","OutboxLimit":10000,"OutboxBytesLimit":134217728,"ReadLagLimit":5000}}`), &status); err != nil {
		t.Fatal(err)
	}
	leader := status.Replication
	if !leader.supported("region-a") || !leader.equal(leader) {
		t.Fatal("current three-region source config rejected")
	}
	for _, tc := range []struct {
		name      string
		change    func(*storageReplication)
		supported bool
	}{
		{"missing destination", func(r *storageReplication) { r.TargetRegions = []string{"region-b"} }, true},
		{"duplicate destinations", func(r *storageReplication) { r.TargetRegions = []string{"region-b", "region-b"} }, false},
		{"unknown destination", func(r *storageReplication) { r.TargetRegions = []string{"region-b", "unexpected"} }, false},
		{"source on master", func(r *storageReplication) { r.SourceRegion = "region-a" }, false},
		{"different limit", func(r *storageReplication) { r.OutboxLimit++ }, true},
		{"different byte limit", func(r *storageReplication) { r.OutboxBytesLimit++ }, true},
		{"different lag limit", func(r *storageReplication) { r.ReadLagLimit-- }, true},
		{"invalid lag limit", func(r *storageReplication) { r.ReadLagLimit = r.OutboxLimit + 1 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			learner := leader
			tc.change(&learner)
			if leader.equal(learner) || learner.supported("region-a") != tc.supported {
				t.Fatalf("unexpected equality/template verdict: %+v", learner)
			}
		})
	}
	incoming := storageReplication{SourceRegion: "region-a", SourceGroupID: sourceGroup, OutboxLimit: 10000, ReadLagLimit: 5000, OutboxBytesLimit: 134217728}
	if !incoming.supported("region-b") || incoming.supported("region-a") || incoming.equal(leader) {
		t.Fatal("slave replication identity check failed")
	}
	incoming.TargetRegions = []string{"region-c"}
	if incoming.supported("region-b") {
		t.Fatal("slave with outgoing destination accepted")
	}
}
