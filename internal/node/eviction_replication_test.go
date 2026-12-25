package node

import (
	"bytes"
	"context"
	"reflect"
	"slices"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/internal/store"
)

func putReplicationKey(t *testing.T, m *StateMachine, key string, data []byte) uint64 {
	t.Helper()
	result, err := m.Put(context.Background(), &pb.PutRequest{Key: key, Data: data})
	if err != nil || result.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatalf("Put(%q): %v, %v", key, result, err)
	}
	return result.Rev
}

func deliverReplicationEntry(t *testing.T, source, target *StateMachine, entry *rpb.Entry) *rpb.ReplicateRequest {
	t.Helper()
	req := &rpb.ReplicateRequest{SourceRegion: "a", TargetRegion: "b", StreamId: "a/0/1", Entry: entry}
	if _, err := target.Replicate(req); err != nil {
		t.Fatal(err)
	}
	if _, err := source.AckOutbox(&rpb.AckOutboxRequest{Id: entry.Id, TargetRegion: "b"}); err != nil {
		t.Fatal(err)
	}
	return req
}

func drainReplication(t *testing.T, source, target *StateMachine) []string {
	t.Helper()
	var keys []string
	for {
		out, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
		if err != nil {
			t.Fatal(err)
		}
		if out.Entry == nil {
			return keys
		}
		keys = append(keys, out.Entry.Key)
		deliverReplicationEntry(t, source, target, out.Entry)
	}
}

func TestReplicationIncludesAcknowledgedEvictionsAfterRestore(t *testing.T) {
	cfg := store.Config{MaxVersions: 1, MaxBytes: 500, MaxValueBytes: 256}
	source := replicationMachineWithStore(t, true, 10, cfg)
	// The receiver has more memory: its own LRU cannot hide missing eviction events.
	target := replicationMachine(t, false, 10)
	for _, key := range []string{"a", "b", "c"} {
		putReplicationKey(t, source, key, bytes.Repeat([]byte("x"), 10))
	}
	drainReplication(t, source, target)
	putReplicationKey(t, source, "d", bytes.Repeat([]byte("y"), 200))
	if source.outboxPending["b"].Load() != 3 {
		t.Fatalf("pending = %d, want two evictions and a write", source.outboxPending["b"].Load())
	}
	checkpoint, err := source.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := replicationMachineWithStore(t, true, 10, cfg)
	if err := restored.Restore(checkpoint); err != nil {
		t.Fatal(err)
	}
	if keys := drainReplication(t, restored, target); !slices.Equal(keys, []string{"a", "b", "d"}) {
		t.Fatalf("replication order = %v, want evictions before write", keys)
	}
	for _, key := range []string{"a", "b", "c", "d"} {
		if !reflect.DeepEqual(restored.s.Versions(key), target.s.Versions(key)) {
			t.Fatalf("regions disagree on %q", key)
		}
	}
	if restored.outboxPending["b"].Load() != 0 || len(target.outboxPending) != 0 {
		t.Fatal("ACK did not drain source, or receiver generated outgoing events")
	}
}

func TestEvictingPutTriggersSnapshotWhenBatchExceedsOutboxLimit(t *testing.T) {
	cfg := store.Config{MaxVersions: 1, MaxBytes: 500, MaxValueBytes: 256}
	source := replicationMachineWithStore(t, true, 3, cfg)
	target := replicationMachine(t, false, 10)
	for _, key := range []string{"a", "b", "c"} {
		putReplicationKey(t, source, key, bytes.Repeat([]byte("x"), 10))
	}
	drainReplication(t, source, target)
	last := putReplicationKey(t, source, "c", bytes.Repeat([]byte("z"), 10))
	pending := source.outboxPending["b"].Load()
	data := bytes.Repeat([]byte("y"), 200)
	if rev := putReplicationKey(t, source, "d", data); rev != last+1 {
		t.Fatalf("unexpected revision %d after %d", rev, last)
	}
	out, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if err != nil || !out.GetNeedsSnapshot() || out.GetEntry() != nil {
		t.Fatalf("want snapshot recovery for the lagging target, got %v, %v", out, err)
	}
	if source.outboxPending["b"].Load() != pending+3 ||
		source.s.Peek("a", 0).Status != store.GetMiss ||
		source.s.Peek("b", 0).Status != store.GetMiss {
		t.Fatal("write did not apply both evictions and account for all events")
	}
}

func TestDelayedEvictionCannotEraseRecreatedKey(t *testing.T) {
	source := replicationMachineWithStore(t, true, 10, store.Config{MaxValueBytes: 16, MaxBytes: 176})
	target := replicationMachine(t, false, 10)
	putReplicationKey(t, source, "key", []byte("old"))
	drainReplication(t, source, target)
	putReplicationKey(t, source, "other", []byte("other"))
	old, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if err != nil || old.Entry.GetKey() != "key" || len(old.Entry.Versions) != 0 {
		t.Fatal("missing explicit eviction", old, err)
	}
	rev := putReplicationKey(t, source, "key", []byte("new"))
	current, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if err != nil || !reflect.DeepEqual(old.GetEntry(), current.GetEntry()) || current.GetEntry().GetMutation() != rpb.Mutation_MUTATION_DELETE {
		t.Fatal("recreating the key changed the original eviction", current, err)
	}
	// A sender may still carry the earlier deletion. Later events restore the key;
	// retrying the old payload after ACK loss must not delete that new revision.
	delayed := deliverReplicationEntry(t, source, target, old.Entry)
	drainReplication(t, source, target)
	checkpoint, err := target.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := replicationMachine(t, false, 10)
	if err := restored.Restore(checkpoint); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Replicate(delayed); err != nil {
		t.Fatal(err)
	}
	if got := restored.s.Peek("key", 0); got.Status != store.GetHit || got.LatestRev != rev || string(got.Version.Data) != "new" {
		t.Fatal("old eviction erased recreated key", got)
	}
	if restored.s.Peek("other", 0).Status != store.GetMiss {
		t.Fatal("second eviction was lost")
	}
}

func TestReplicationDropsEvictedVersions(t *testing.T) {
	for _, tt := range []struct {
		name     string
		cfg      store.Config
		retained int
	}{
		{name: "version limit", cfg: store.Config{MaxVersions: 2}, retained: 2},
		{name: "memory limit", cfg: store.Config{MaxBytes: 208, MaxValueBytes: 64}, retained: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := replicationMachineWithStore(t, true, 10, tt.cfg)
			target := replicationMachine(t, false, 10)
			for i := 0; i < 3; i++ {
				putReplicationKey(t, source, "k", bytes.Repeat([]byte{byte(i)}, 32))
				want := []string{"k"}
				if i >= tt.retained {
					want = []string{"k", "k"}
				}
				if keys := drainReplication(t, source, target); !slices.Equal(keys, want) {
					t.Fatalf("replication keys = %v, want %v", keys, want)
				}
			}
			versions := target.s.Versions("k")
			if len(versions) != tt.retained || !reflect.DeepEqual(versions, source.s.Versions("k")) {
				t.Fatal("regions disagree on retained versions", versions)
			}
		})
	}
}
