package console

import (
	"bytes"
	"encoding/binary"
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
	settings.Replication.OutboxLimit = 120
	tmpl := d.nodePayload(node, "sha256:approved", "network-id", []seedPeer{{Node: "a-1", Peer: "1"}}, settings)
	command, ok := tmpl["Cmd"].([]string)
	if !ok {
		t.Fatal("missing Storage Node command")
	}
	for _, want := range []string{"--join", "--peer=1,a-1,a-1:28091,http://a-1:28191/raft", "--max-bytes=100663296", "--max-versions=3", "--replication-outbox-limit=120"} {
		if !slices.Contains(command, want) {
			t.Fatalf("template missing %q", want)
		}
	}
}
