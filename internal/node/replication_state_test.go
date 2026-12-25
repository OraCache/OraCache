package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"reflect"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/cpagent"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/ttl"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func replicationMachine(t *testing.T, source bool, limit int) *StateMachine {
	return replicationMachineWithStore(t, source, limit, store.Config{})
}

func replicationMachineWithStore(t *testing.T, source bool, limit int, storeConfig store.Config) *StateMachine {
	t.Helper()
	s, err := store.New(storeConfig)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Region: "b", GroupID: "b/0/1", Replication: replication.Config{SourceRegion: "a", SourceGroupID: "a/0/1", OutboxLimit: limit}}
	if source {
		cfg = Config{Region: "a", GroupID: "a/0/1", Replication: replication.Config{TargetRegions: []string{"b"}, OutboxLimit: limit}}
	}
	state, err := replication.NewState(replication.StateOptions{
		Region: cfg.Region, GroupID: cfg.GroupID, Config: cfg.Replication,
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewStateMachine(s, state)
}

func TestOutboxKeepsOriginalMutationsAndAcknowledgesOnlyOneID(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	one, err := m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("one")})
	if err != nil {
		t.Fatal(err)
	}
	old, _ := m.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	two, err := m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("two")})
	if err != nil {
		t.Fatal(err)
	}
	if string(old.Entry.Versions[0].Data) != "one" {
		t.Fatal("read returned shared storage")
	}
	current, _ := m.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if len(current.Entry.Versions) != 1 || current.Entry.Versions[0].Rev != one.Rev || string(current.Entry.Versions[0].Data) != "one" {
		t.Fatalf("earlier outbox entry changed: %v", current)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: 2}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("accepted out-of-order ACK", err)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: 1}); err != nil {
		t.Fatal("ACK retry", err)
	}
	next, _ := m.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if next.Entry.GetId() != 2 || next.Entry.Versions[0].Rev != two.Rev {
		t.Fatal("ACK erased a later change", next)
	}
	if _, err := m.Delete(ctx, &pb.DeleteRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: 2}); err != nil {
		t.Fatal(err)
	}
	absent, _ := m.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if absent.Entry.GetMutation() != rpb.Mutation_MUTATION_DELETE || absent.Entry.GetDeleteRev() != 0 {
		t.Fatal("expected whole-key deletion", absent)
	}
}

func TestOutboxOverflowOnlyCountsSuccessfulChanges(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 1)
	expected := uint64(99)
	conflict, err := m.Put(ctx, &pb.PutRequest{Key: "k", ExpectedRev: &expected})
	if err != nil || conflict.Status != pb.PutStatus_PUT_STATUS_CONFLICT || hasPending(t, m) {
		t.Fatal(conflict, err)
	}
	if _, err := m.Delete(ctx, &pb.DeleteRequest{Key: "absent"}); err != nil || hasPending(t, m) {
		t.Fatal(err)
	}
	if _, err := m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	conflict, err = m.Put(ctx, &pb.PutRequest{Key: "k", ExpectedRev: &expected})
	if err != nil || conflict.Status != pb.PutStatus_PUT_STATUS_CONFLICT || m.replication.NeedsSnapshot("b") {
		t.Fatal(conflict, err)
	}
	if _, err := m.Delete(ctx, &pb.DeleteRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if m.s.Peek("k", 0).Status != store.GetMiss || !m.replication.NeedsSnapshot("b") || !m.replication.ReadPaused("b") {
		t.Fatal("successful mutation should evict only the lagging target's journal cursor")
	}
}

func TestReplicatedMutationsReproduceEviction(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	cfg := store.Config{MaxValueBytes: 16, MaxBytes: 176}
	s, err := store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	m.s = s
	if _, err := m.Put(ctx, &pb.PutRequest{Key: "first", Data: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Put(ctx, &pb.PutRequest{Key: "second", Data: []byte("two")}); err != nil {
		t.Fatal(err)
	}
	if s.Peek("first", 0).Status != store.GetMiss {
		t.Fatal("test did not evict first key")
	}
	dest := replicationMachine(t, false, 10)
	dest.s, err = store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range []struct {
		key      string
		mutation rpb.Mutation
	}{
		{"first", rpb.Mutation_MUTATION_PUT},
		{"first", rpb.Mutation_MUTATION_DELETE},
		{"second", rpb.Mutation_MUTATION_PUT},
	} {
		pending, err := m.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
		if err != nil || pending.GetEntry().GetKey() != event.key || pending.GetEntry().GetMutation() != event.mutation {
			t.Fatal("unexpected replication entry", pending, err)
		}
		req := incoming(pending.Entry.Id)
		req.Entry = pending.Entry
		if _, err := dest.Replicate(req); err != nil {
			t.Fatal(err)
		}
		if _, err := m.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: pending.Entry.Id}); err != nil {
			t.Fatal(err)
		}
	}
	if dest.s.Peek("first", 0).Status != store.GetMiss || dest.s.Peek("second", 0).Status != store.GetHit {
		t.Fatal("replica did not reproduce source eviction")
	}
}

func TestSnapshotReplacesStaleKeysAndRetainsWritesAfterTheCut(t *testing.T) {
	ctx := context.Background()
	replicaCfg := store.Config{MaxVersions: 1, MaxBytes: 128, MaxValueBytes: 16}
	a := replicationMachine(t, true, 2)
	b := replicationMachineWithStore(t, false, 10, replicaCfg)
	read := &rpb.ReadOutboxRequest{TargetRegion: "b"}
	deliver := func(generation uint64) {
		t.Helper()
		out, err := a.ReadOutbox(read)
		if err != nil || out.GetEntry() == nil {
			t.Fatal(out, err)
		}
		entry := incoming(out.Entry.Id)
		entry.Entry, entry.Generation = out.Entry, generation
		if _, err := b.Replicate(entry); err != nil {
			t.Fatal(err)
		}
		if _, err := a.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: entry.Entry.Id, Generation: generation}); err != nil {
			t.Fatal(err)
		}
	}
	put := func(key, value string) uint64 {
		t.Helper()
		return putReplicationKey(t, a, key, []byte(value))
	}
	put("gone", "old value")
	deliver(0)
	if _, err := a.Delete(ctx, &pb.DeleteRequest{Key: "gone"}); err != nil {
		t.Fatal(err)
	}
	olderRev := put("changed", "older")
	beforeRev := put("changed", "before")
	put("other", "forces overflow")
	point, err := a.BeginResync(&rpb.BeginResyncRequest{TargetRegion: "b"})
	if err != nil {
		t.Fatal(err)
	}
	req := &rpb.InstallSnapshotRequest{
		SourceRegion: "a", SourceGroupId: "a/0/1", TargetRegion: "b", TargetGroupId: "b/0/1",
		Point: point, Phase: rpb.SnapshotPhase_SNAPSHOT_PHASE_BEGIN,
	}
	if _, err := b.InstallSnapshot(req); err != nil {
		t.Fatal(err)
	}
	afterRev := put("changed", "during transfer")
	var data bytes.Buffer
	if err := a.snapshots["b"].encode(ctx, &data); err != nil {
		t.Fatal(err)
	}
	req.Phase, req.Data = rpb.SnapshotPhase_SNAPSHOT_PHASE_CHUNK, data.Bytes()
	if _, err := b.InstallSnapshot(req); err != nil {
		t.Fatal(err)
	}
	req.Phase, req.Offset, req.Data = rpb.SnapshotPhase_SNAPSHOT_PHASE_COMMIT, uint64(data.Len()), nil
	if _, err := b.InstallSnapshot(req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("accepted a snapshot without checksum: %v", err)
	}
	digest := sha256.Sum256(data.Bytes())
	req.Sha256 = digest[:]
	if _, err := b.InstallSnapshot(req); err != nil {
		t.Fatal(err)
	}
	if b.s.Peek("gone", 0).Status != store.GetMiss || b.s.Peek("other", 0).Status != store.GetHit {
		t.Fatal("snapshot must replace stale keys with the master's retained keys")
	}
	if got := b.s.Peek("changed", 0); got.Version.Rev != beforeRev || string(got.Version.Data) != "before" {
		t.Fatalf("snapshot did not install the newest revision at the cut: %+v", got)
	}
	if b.s.Peek("changed", olderRev).Status != store.GetVersionNotFound {
		t.Fatal("snapshot ignored the replica's version limit")
	}
	if b.s.Stats().Bytes <= replicaCfg.MaxBytes {
		t.Fatal("a replica must preserve the master's keys even above its local memory budget")
	}
	checkpoint, err := b.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	b = replicationMachineWithStore(t, false, 10, replicaCfg)
	if err := b.Restore(checkpoint); err != nil {
		t.Fatalf("restore replica's own checkpoint after import: %v", err)
	}
	if _, err := a.ConfirmSnapshot(&rpb.ConfirmSnapshotRequest{TargetRegion: "b", Point: point}); err != nil {
		t.Fatal(err)
	}
	if !a.replication.ReadPaused("b") {
		t.Fatal("resumed reads before reaching the catch-up watermark")
	}
	deliver(point.Generation)
	if got := b.s.Peek("changed", 0); a.replication.ReadPaused("b") || got.Version.Rev != afterRev || string(got.Version.Data) != "during transfer" {
		t.Fatalf("failed to catch up from the first event after the snapshot: %+v", got)
	}
}

func incoming(id uint64, versions ...*rpb.Version) *rpb.ReplicateRequest {
	return &rpb.ReplicateRequest{SourceRegion: "a", TargetRegion: "b", StreamId: "a/0/1", Entry: &rpb.Entry{Id: id, Key: "k", Versions: versions}}
}

func TestReceiverDeduplicationDeletionAndCheckpoint(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, false, 10)
	if _, err := m.Put(ctx, &pb.PutRequest{Key: "k"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("replica accepted client write", err)
	}
	req := incoming(1, &rpb.Version{Rev: 42, Data: []byte("one")}, &rpb.Version{Rev: 49, Data: []byte("two")})
	if _, err := m.Replicate(req); err != nil {
		t.Fatal(err)
	}
	if got := m.s.Peek("k", 42); string(got.Version.Data) != "one" || got.LatestRev != 49 {
		t.Fatal(got)
	}
	if _, err := m.Replicate(incoming(3)); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("accepted gap", err)
	}
	wrong := incoming(2)
	wrong.StreamId = "new-stream"
	if _, err := m.Replicate(wrong); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("accepted wrong stream", err)
	}
	wrong = incoming(2)
	wrong.ShardId = 1
	if _, err := m.Replicate(wrong); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("accepted wrong shard", err)
	}
	if _, err := m.Replicate(incoming(2)); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := replicationMachine(t, false, 10)
	if err := restored.Restore(checkpoint); err != nil {
		t.Fatal(err)
	}
	ack, err := restored.Replicate(req)
	if err != nil || ack.AppliedId != 2 || restored.s.Peek("k", 0).Status != store.GetMiss {
		t.Fatal("retry resurrected deletion", ack, err)
	}
	if _, err := restored.Replicate(incoming(3, &rpb.Version{Rev: 55, Data: []byte("three")})); err != nil {
		t.Fatal(err)
	}
	if restored.s.Peek("k", 0).LatestRev != 55 || hasPending(t, restored) {
		t.Fatal("incoming generated outbox or changed revision")
	}
}

func TestReplicationCarriesDataVersionsAndDeletedWatermark(t *testing.T) {
	ctx := t.Context()
	source := replicationMachine(t, true, 10)
	receiver := replicationMachine(t, false, 10)
	newest, older := int64(100), int64(50)
	config := source.s.Config()
	config.StaleVersionPolicy = store.KeepHistory
	var err error
	source.s, err = store.New(config)
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []*pb.PutRequest{
		{Key: "k", Data: []byte("head"), Version: &newest},
		{Key: "k", Data: []byte("history"), Version: &older},
	} {
		if response, err := source.Put(ctx, request); err != nil || response.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatal(response, err)
		}
	}
	for expected := uint64(1); expected <= 3; expected++ {
		if expected == 3 {
			if result, err := source.Delete(ctx, &pb.DeleteRequest{Key: "k"}); err != nil || result.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
				t.Fatal(result, err)
			}
		}
		out, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
		if err != nil || out.GetEntry().GetId() != expected {
			t.Fatal(out, err)
		}
		if expected < 3 {
			want := []int64{newest, older}[expected-1]
			if len(out.Entry.Versions) != 1 || out.Entry.Versions[0].GetVersion() != want {
				t.Fatalf("expected immutable version %d: %v", want, out)
			}
		}
		request := incoming(expected)
		request.Entry = out.Entry
		if _, err := receiver.Replicate(request); err != nil {
			t.Fatal(err)
		}
		if _, err := source.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: expected}); err != nil {
			t.Fatal(err)
		}
		if expected < 3 {
			if head := receiver.s.Peek("k", 0); head.Version.Rev != 1 || head.LatestRev != expected || head.Version.Timestamp == nil || *head.Version.Timestamp != newest || string(head.Version.Data) != "head" {
				t.Fatal(head)
			}
		}
	}
	if versions, maxVersion := receiver.s.VersionState("k"); len(versions) != 0 || maxVersion == nil || *maxVersion != newest {
		t.Fatal(versions, maxVersion)
	}
}

func TestSourceCheckpointIncludesQueueAndCounter(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	_, _ = m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("one")})
	_, _ = m.Put(ctx, &pb.PutRequest{Key: "other", Data: []byte("two")})
	_, _ = m.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: 1})
	encode := m.CaptureCheckpoint()
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Delete(ctx, &pb.DeleteRequest{Key: "other"}); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := encode(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	restored := replicationMachine(t, true, 10)
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	next, _ := restored.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if next.Entry.GetId() != 2 || next.Entry.Key != "other" || len(next.Entry.Versions) != 1 || next.Entry.Versions[0].Rev != 2 || string(next.Entry.Versions[0].Data) != "two" {
		t.Fatal(next)
	}
	_, _ = restored.Put(ctx, &pb.PutRequest{Key: "new"})
	next, _ = restored.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if _, err := restored.AckOutbox(&rpb.AckOutboxRequest{TargetRegion: "b", Id: next.Entry.GetId()}); err != nil {
		t.Fatal(err)
	}
	next, _ = restored.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if next.Entry.GetId() != 3 {
		t.Fatal("sequence was reused")
	}
	before, _ := restored.Checkpoint()
	var corrupt stateCheckpoint
	_ = json.Unmarshal(data, &corrupt)
	var stream map[string]json.RawMessage
	if err := json.Unmarshal(corrupt.Replication, &stream); err != nil {
		t.Fatal(err)
	}
	stream["Outbox"] = json.RawMessage(`[{"ID":100,"Key":"other"}]`)
	corrupt.Replication, _ = json.Marshal(stream)
	broken, _ := json.Marshal(corrupt)
	if err := restored.Restore(broken); err == nil {
		t.Fatal("accepted broken checkpoint")
	}
	after, _ := restored.Checkpoint()
	if string(before) != string(after) {
		t.Fatal("invalid restore changed state")
	}
}

func TestRestoreSingleTargetCheckpointWithKeyReferences(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	first := putReplicationKey(t, m, "key", []byte("first"))
	latest := putReplicationKey(t, m, "key", []byte("second"))
	storeData, err := m.s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(stateCheckpoint{
		Format: 2,
		Store:  storeData,
		Replication: json.RawMessage(`{
			"Identity":{"Region":"a","ShardID":0,"GroupID":"a/0/1",
				"Config":{"TargetRegion":"b","SourceRegion":"","SourceGroupID":"","OutboxLimit":10}},
			"NextID":1,"AckedID":0,"Outbox":[{"ID":1,"Key":"key"}],"AppliedID":0
		}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	restored := replicationMachine(t, true, 10)
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	read := &rpb.ReadOutboxRequest{TargetRegion: "b"}
	before, err := restored.ReadOutbox(read)
	if err != nil || len(before.GetEntry().GetVersions()) != 2 || string(before.Entry.Versions[0].Data) != "first" {
		t.Fatal(before, err)
	}
	// A committed ACK from the previous format omitted the target region.
	if _, err := restored.AckOutbox(&rpb.AckOutboxRequest{Id: 1}); err != nil {
		t.Fatal(err)
	}
	putReplicationKey(t, restored, "key", []byte("third"))
	after, err := restored.ReadOutbox(read)
	if err != nil || after.GetEntry().GetId() != 2 || after.Entry.GetMutation() != rpb.Mutation_MUTATION_PUT {
		t.Fatal(after, err)
	}

	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Delete(ctx, &pb.DeleteRequest{Key: "key", Rev: latest}); err != nil {
		t.Fatal(err)
	}
	out, err := restored.ReadOutbox(read)
	if err != nil || out.GetEntry() != nil || !out.GetNeedsSnapshot() || !restored.replication.ReadPaused("b") {
		t.Fatalf("expected snapshot instead of stale legacy history: %v, %v", out, err)
	}
	point, err := restored.BeginResync(&rpb.BeginResyncRequest{TargetRegion: "b", PreviousGeneration: out.Generation})
	if err != nil || point.GetPosition() != 2 {
		t.Fatal(point, err)
	}
	var snapshot bytes.Buffer
	if err := restored.snapshots["b"].encode(ctx, &snapshot); err != nil {
		t.Fatal(err)
	}
	replica := replicationMachine(t, false, 10)
	if err := replica.s.ImportReplicationSnapshot(snapshot.Bytes()); err != nil {
		t.Fatal(err)
	}
	if got := replica.s.Peek("key", 0); got.Status != store.GetMiss || got.LatestRev != latest {
		t.Fatalf("replica resurrected deleted latest revision: %+v", got)
	}
	if got := replica.s.Peek("key", first); got.Status != store.GetHit || string(got.Version.Data) != "first" {
		t.Fatalf("replica lost retained history: %+v", got)
	}
}

func TestReplicationCheckpointRejectsOldFormatAndDifferentConfig(t *testing.T) {
	m := replicationMachine(t, true, 10)
	_, err := m.Put(context.Background(), &pb.PutRequest{Key: "k", Data: []byte("one")})
	if err != nil {
		t.Fatal(err)
	}
	data, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	var checkpoint stateCheckpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		t.Fatal(err)
	}
	var saved struct {
		Identity struct{ Config replication.Config }
	}
	if err := json.Unmarshal(checkpoint.Replication, &saved); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(saved.Identity.Config, m.replication.Config()) {
		t.Fatal("checkpoint lost replication config")
	}
	checkpoint.Format = 1
	oldFormat, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if err := replicationMachine(t, true, 10).Restore(oldFormat); err == nil {
		t.Fatal("accepted old checkpoint format")
	}
	restored := replicationMachine(t, true, 10)
	cfg := restored.replication.Config()
	cfg.TargetRegions = []string{"c"}
	restored.replication, err = replication.NewState(replication.StateOptions{
		Region: "a", GroupID: "a/0/1", Config: cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Restore(data); err == nil {
		t.Fatal("accepted checkpoint for a different target region")
	}
	if restored.s.Peek("k", 0).Status != store.GetMiss {
		t.Fatal("rejected checkpoint changed store")
	}
}

func hasPending(t *testing.T, m *StateMachine) bool {
	t.Helper()
	if len(m.replication.Config().TargetRegions) == 0 {
		return false
	}
	out, err := m.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if err != nil {
		t.Fatal(err)
	}
	return out.Entry != nil
}

func TestDisabledReplicationKeepsStoreCheckpoint(t *testing.T) {
	s, err := store.New(store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	state, err := replication.NewState(replication.StateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sm := NewStateMachine(s, state)
	data, err := sm.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
}

func TestFailedStoreRestoreDoesNotInstallReplicationPosition(t *testing.T) {
	m := replicationMachine(t, false, 10)
	if _, err := m.Replicate(incoming(1, &rpb.Version{Rev: 42, Data: []byte("one")})); err != nil {
		t.Fatal(err)
	}
	data, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := replicationMachine(t, false, 10)
	before, err := restored.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	var snapshot stateCheckpoint
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	snapshot.Store = json.RawMessage(`{}`)
	broken, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Restore(broken); err == nil {
		t.Fatal("accepted invalid store snapshot")
	}
	after, err := restored.Checkpoint()
	if err != nil || string(before) != string(after) {
		t.Fatal("failed restore changed state", err)
	}
	if _, err := restored.Replicate(incoming(1, &rpb.Version{Rev: 42, Data: []byte("one")})); err != nil {
		t.Fatal(err)
	}
	if got := restored.s.Peek("k", 42); got.Status != store.GetHit {
		t.Fatal(got)
	}
}

func TestReplicaPreservesContentsOverBudgetAndRestores(t *testing.T) {
	cfg := store.Config{
		MaxVersions:   3,
		MaxValueBytes: 16,
		MaxBytes:      128,
	}

	newReplica := func() *StateMachine {
		t.Helper()
		m := replicationMachine(t, false, 10)
		s, err := store.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		m.s = s
		return m
	}

	entries := []*rpb.Entry{
		{
			Id: 1, Key: "a", Mutation: rpb.Mutation_MUTATION_PUT,
			Versions: []*rpb.Version{{Rev: 1, Data: bytes.Repeat([]byte("a"), 16)}},
		},
		{
			Id: 2, Key: "b", Mutation: rpb.Mutation_MUTATION_PUT,
			Versions: []*rpb.Version{{Rev: 2, Data: bytes.Repeat([]byte("b"), 16)}},
		},
		{
			Id: 3, Key: "b", Mutation: rpb.Mutation_MUTATION_PUT,
			Versions: []*rpb.Version{{Rev: 3, Data: bytes.Repeat([]byte("c"), 16)}},
		},
	}

	m := newReplica()
	for _, entry := range entries {
		res, err := m.Replicate(&rpb.ReplicateRequest{
			SourceRegion: "a",
			TargetRegion: "b",
			StreamId:     "a/0/1",
			Entry:        entry,
		})
		if err != nil || res.GetAppliedId() != entry.Id {
			t.Fatalf("replicate %d: %v, %v", entry.Id, res, err)
		}
	}

	checkContents := func(m *StateMachine) {
		t.Helper()
		for _, entry := range entries {
			for _, version := range entry.Versions {
				got := m.s.Peek(entry.Key, version.Rev)
				if got.Status != store.GetHit ||
					!bytes.Equal(got.Version.Data, version.Data) {
					t.Fatalf(
						"lost key %q revision %d: %+v",
						entry.Key, version.Rev, got,
					)
				}
			}
		}
		if m.s.Stats().Bytes <= cfg.MaxBytes {
			t.Fatal("test must exceed the local memory budget")
		}
		if len(m.outboxPending) != 0 {
			t.Fatal("replica generated outgoing events")
		}
	}
	checkContents(m)

	storeCheckpoint, err := m.s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	strict := newReplica()
	if err := strict.s.Restore(storeCheckpoint); err == nil {
		t.Fatal("ordinary restore accepted an over-budget checkpoint")
	}

	checkpoint, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := newReplica()
	if err := restored.Restore(checkpoint); err != nil {
		t.Fatal(err)
	}
	checkContents(restored)

	again, err := restored.Checkpoint()
	if err != nil || !bytes.Equal(checkpoint, again) {
		t.Fatal("checkpoint changed after restore", err)
	}
}

func TestTombstoneExpiryReplicates(t *testing.T) {
	a := replicationMachine(t, true, 10)
	b := replicationMachine(t, false, 10)
	p, err := a.PutWithExpiration(&spb.PutWithExpirationRequest{Request: &pb.PutRequest{Key: "k"}, ExpiresAtUnixMs: 1000})
	if err != nil || p.GetRev() == 0 {
		t.Fatal(p, err)
	}
	if _, err := a.Delete(t.Context(), &pb.DeleteRequest{Key: "k", Rev: p.Rev}); err != nil {
		t.Fatal(err)
	}
	drainReplication(t, a, b)
	if got := b.s.Peek("k", 0); got.Status != store.GetMiss || got.LatestRev != p.Rev {
		t.Fatal(got)
	}
	if _, err := a.Expire(&spb.ExpireRequest{CutoffUnixMs: 1000, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	drainReplication(t, a, b)
	if got := b.s.Peek("k", 0); got.Status != store.GetMiss || got.LatestRev != 0 {
		t.Fatal("replica retained expired tombstone", got)
	}
}

func TestTTLDeletionReplicatesAfterSourceRestore(t *testing.T) {
	source := replicationMachine(t, true, 10)
	target := replicationMachine(t, false, 10)

	for _, value := range []string{"old", "new"} {
		res, err := source.PutWithExpiration(&spb.PutWithExpirationRequest{
			Request:         &pb.PutRequest{Key: "k", Data: []byte(value)},
			ExpiresAtUnixMs: 10_000,
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put: %v, %v", res, err)
		}
	}

	drain := func(source *StateMachine) int {
		t.Helper()
		count := 0
		for {
			out, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
			if err != nil {
				t.Fatal(err)
			}
			if out.Entry == nil {
				return count
			}

			if _, err := target.Replicate(&rpb.ReplicateRequest{
				SourceRegion: "a",
				TargetRegion: "b",
				StreamId:     "a/0/1",
				Entry:        out.Entry,
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := source.AckOutbox(&rpb.AckOutboxRequest{
				Id: out.Entry.Id,
			}); err != nil {
				t.Fatal(err)
			}
			count++
		}
	}

	drain(source)
	if len(target.s.Versions("k")) != 2 {
		t.Fatal("both versions must reach the slave before expiration")
	}

	res, err := source.Expire(&spb.ExpireRequest{
		CutoffUnixMs: 10_000,
		Limit:        10,
	})
	if err != nil || len(res.GetExpiredKeys()) != 1 ||
		res.ExpiredKeys[0] != "k" {
		t.Fatalf("expire: %v, %v", res, err)
	}
	if source.s.Peek("k", 0).Status != store.GetMiss {
		t.Fatal("expired key remains on master")
	}
	if source.outboxPending["b"].Load() != 1 {
		t.Fatal("TTL deletion was not counted in outbox")
	}

	checkpoint, err := source.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := replicationMachine(t, true, 10)
	if err := restored.Restore(checkpoint); err != nil {
		t.Fatal(err)
	}

	if count := drain(restored); count != 1 {
		t.Fatalf("delivered %d events, want one TTL deletion", count)
	}
	if len(target.s.Versions("k")) != 0 {
		t.Fatal("TTL deletion did not remove all versions on slave")
	}
	if restored.outboxPending["b"].Load() != 0 {
		t.Fatal("ACK did not update outbox metric")
	}
}

func TestTTLExpirationTriggersSnapshotWhenOutboxCannotFit(t *testing.T) {
	source := replicationMachine(t, true, 2)

	for _, key := range []string{"a", "b"} {
		res, err := source.PutWithExpiration(&spb.PutWithExpirationRequest{
			Request:         &pb.PutRequest{Key: key, Data: []byte("value")},
			ExpiresAtUnixMs: 10_000,
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put: %v, %v", res, err)
		}

		out, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
		if err != nil || out.Entry == nil {
			t.Fatalf("read outbox: %v, %v", out, err)
		}
		if _, err := source.AckOutbox(&rpb.AckOutboxRequest{
			Id: out.Entry.Id,
		}); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := source.Put(context.Background(), &pb.PutRequest{
		Key: "pending",
	}); err != nil {
		t.Fatal(err)
	}

	res, err := source.Expire(&spb.ExpireRequest{CutoffUnixMs: 10_000, Limit: 10})
	if err != nil || len(res.GetExpiredKeys()) != 2 {
		t.Fatalf("expire: %v, %v", res, err)
	}
	if source.s.Peek("a", 0).Status != store.GetMiss ||
		source.s.Peek("b", 0).Status != store.GetMiss {
		t.Fatal("expiration did not remove both keys")
	}
	out, err := source.ReadOutbox(&rpb.ReadOutboxRequest{TargetRegion: "b"})
	if err != nil || !out.GetNeedsSnapshot() || out.GetEntry() != nil {
		t.Fatalf("expected snapshot recovery for the lagging target, got %v, %v", out, err)
	}
	if source.outboxPending["b"].Load() != 3 {
		t.Fatal("pending metric did not account for both expiration events")
	}
}

func TestRemoteReadReportsFollowAppliedMembership(t *testing.T) {
	t.Parallel()

	cfg := cpconfigtest.ConfigWithCount(1, 1)
	cfg.Partitions[1].GroupID = "us/0/1"
	holder := cpconfig.NewHolder()
	if err := holder.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	n := &Node{cfg: Config{NodeID: "eu-1", Region: "eu", GroupID: "eu/0/1"}}
	var err error
	n.agent, err = cpagent.New(cpagent.Options{
		NodeID: "eu-1", Region: "eu", Client: noControlPlaneIO{},
		Statuses: n, Holder: holder,
	})
	if err != nil {
		t.Fatal(err)
	}
	buffer := ttl.NewBuffer(10)
	receiver, err := ttl.NewReceiver(ttl.ReceiverOptions{
		Region: "eu", GroupID: "eu/0/1", ShardID: 0,
		Buffer: buffer,
		// Leader readiness is covered by TestReadBatchReceiverTopology.
		CanAccept:      func() bool { return true },
		ValidateSource: n.validateReadReportSource,
	})
	if err != nil {
		t.Fatal(err)
	}

	checkReport := func(t *testing.T, source string, wantCode codes.Code) {
		t.Helper()
		// Retry the same batch across membership updates: rejection must not
		// remember it, and previous acceptance must not bypass source validation.
		response, err := receiver.ReportReads(context.Background(), &spb.ReportReadsRequest{
			SourceRegion: "us", SourceGroupId: "us/0/1", SourceNodeId: source,
			TargetRegion: "eu", TargetGroupId: "eu/0/1", ShardId: 0,
			BatchId: "reads-" + source,
			Touches: []*spb.KeyTouch{{Key: "key", ObservedRev: 7}},
		})
		if got := status.Code(err); got != wantCode {
			t.Fatalf("report from %s: code = %v, want %v; error: %v", source, got, wantCode, err)
		}
		var want []ttl.ReadEvent
		if wantCode == codes.OK {
			if response.GetAccepted() != 1 {
				t.Fatalf("accepted = %d, want 1", response.GetAccepted())
			}
			want = []ttl.ReadEvent{{Key: "key", ObservedRev: 7}}
		}
		if got := buffer.Drain(10); !reflect.DeepEqual(got, want) {
			t.Fatalf("buffered reads = %+v, want %+v", got, want)
		}
	}

	t.Run("bootstrap accepts initial replica", func(t *testing.T) {
		checkReport(t, "us-2", codes.OK)
	})
	t.Run("reject new node before membership update", func(t *testing.T) {
		checkReport(t, "us-3", codes.FailedPrecondition)
	})

	// Raft replaces us-2 with us-3 without changing CP revision or placement.
	next := cfg.Clone()
	next.Nodes = append(next.Nodes, cpconfig.Node{
		ID: "us-3", Region: "us", Address: "10.0.1.3:7000", State: cpconfig.NodeStateReady,
	})
	next.Memberships = []cpconfig.GroupMembership{{
		GroupID: "us/0/1", Region: "us", PartitionID: 0,
		ReporterID: 1, Term: 2, Index: 10, Confirmed: true,
		Members: []cpconfig.GroupMember{
			{PeerID: 1, NodeID: "us-1", Address: "10.0.1.1:7000", RaftAddress: "http://us-1:7001/raft", Voter: true},
			{PeerID: 3, NodeID: "us-3", Address: "10.0.1.3:7000", RaftAddress: "http://us-3:7001/raft", Voter: true},
		},
		RemovedIDs: []uint64{2},
	}}
	if err := holder.ApplyView(next); err != nil {
		t.Fatalf("apply membership at the same revision: %v", err)
	}
	if !reflect.DeepEqual(holder.Current().Partitions, cfg.Partitions) || holder.Revision() != cfg.Revision {
		t.Fatal("membership update changed static placement or revision")
	}

	t.Run("accept new voter outside initial placement", func(t *testing.T) {
		checkReport(t, "us-3", codes.OK)
	})
	t.Run("reject removed voter still in initial placement", func(t *testing.T) {
		checkReport(t, "us-2", codes.FailedPrecondition)
	})
}
