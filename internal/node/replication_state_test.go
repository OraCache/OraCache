package node

import (
	"bytes"
	"context"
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
		cfg = Config{Region: "a", GroupID: "a/0/1", Replication: replication.Config{TargetRegion: "b", OutboxLimit: limit}}
	}
	state, err := replication.NewState(replication.StateOptions{
		Region: cfg.Region, GroupID: cfg.GroupID, Config: cfg.Replication,
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewStateMachine(s, state)
}

func TestOutboxReferencesCurrentStateAndAcknowledgesOnlyOneID(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	one, err := m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("one")})
	if err != nil {
		t.Fatal(err)
	}
	old, _ := m.ReadOutbox()
	two, err := m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("two")})
	if err != nil {
		t.Fatal(err)
	}
	if string(old.Entry.Versions[0].Data) != "one" {
		t.Fatal("read returned shared storage")
	}
	current, _ := m.ReadOutbox()
	if len(current.Entry.Versions) != 2 || current.Entry.Versions[0].Rev != one.Rev || current.Entry.Versions[1].Rev != two.Rev {
		t.Fatalf("wrong versions: %v", current)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{Id: 2}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("accepted out-of-order ACK", err)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{Id: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{Id: 1}); err != nil {
		t.Fatal("ACK retry", err)
	}
	next, _ := m.ReadOutbox()
	if next.Entry.GetId() != 2 {
		t.Fatal("ACK erased a later change", next)
	}
	if _, err := m.Delete(ctx, &pb.DeleteRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	absent, _ := m.ReadOutbox()
	if len(absent.Entry.Versions) != 0 {
		t.Fatal("deleted key must be sent as empty set")
	}
}

func TestOutboxCapacityAndOnlySuccessfulChanges(t *testing.T) {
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
	first, err := m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("one")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("lost")}); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	if _, err := m.Delete(ctx, &pb.DeleteRequest{Key: "k"}); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	if v := m.s.Peek("k", 0); v.LatestRev != first.Rev || string(v.Version.Data) != "one" {
		t.Fatal("full outbox mutated storage", v)
	}
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{Id: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Delete(ctx, &pb.DeleteRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	pending, err := m.ReadOutbox()
	if err != nil || pending.Entry.GetId() != 2 {
		t.Fatal("IDs must increase on deletion")
	}
}

func TestPendingEvictedKeyIsSentAsDeletion(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	s, err := store.New(store.Config{MaxValueBytes: 16, MaxBytes: 128})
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
	pending, err := m.ReadOutbox()
	if err != nil || pending.Entry.Key != "first" || len(pending.Entry.Versions) != 0 {
		t.Fatal("evicted key must be replicated as deletion", pending, err)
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

func TestSourceCheckpointIncludesQueueAndCounter(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	_, _ = m.Put(ctx, &pb.PutRequest{Key: "k", Data: []byte("one")})
	_, _ = m.Put(ctx, &pb.PutRequest{Key: "other", Data: []byte("two")})
	_, _ = m.AckOutbox(&rpb.AckOutboxRequest{Id: 1})
	encode := m.CaptureCheckpoint()
	if _, err := m.AckOutbox(&rpb.AckOutboxRequest{Id: 2}); err != nil {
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
	next, _ := restored.ReadOutbox()
	if next.Entry.GetId() != 2 || next.Entry.Key != "other" || len(next.Entry.Versions) != 1 || next.Entry.Versions[0].Rev != 2 || string(next.Entry.Versions[0].Data) != "two" {
		t.Fatal(next)
	}
	_, _ = restored.Put(ctx, &pb.PutRequest{Key: "new"})
	next, _ = restored.ReadOutbox()
	if _, err := restored.AckOutbox(&rpb.AckOutboxRequest{Id: next.Entry.GetId()}); err != nil {
		t.Fatal(err)
	}
	next, _ = restored.ReadOutbox()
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
	if saved.Identity.Config != m.replication.Config() {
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
	cfg.TargetRegion = "c"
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
	if m.replication.Config().TargetRegion == "" {
		return false
	}
	out, err := m.ReadOutbox()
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
			Id:  1,
			Key: "a",
			Versions: []*rpb.Version{
				{Rev: 1, Data: bytes.Repeat([]byte("a"), 16)},
			},
		},
		{
			Id:  2,
			Key: "b",
			Versions: []*rpb.Version{
				{Rev: 2, Data: bytes.Repeat([]byte("b"), 16)},
				{Rev: 3, Data: bytes.Repeat([]byte("c"), 16)},
			},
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
		if m.replication.Pending() != 0 {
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
			out, err := source.ReadOutbox()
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
	if source.outboxPending.Load() != 1 {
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
	if restored.outboxPending.Load() != 0 {
		t.Fatal("ACK did not update outbox metric")
	}
}

func TestTTLExpirationRejectsWholeBatchWhenOutboxCannotFit(t *testing.T) {
	source := replicationMachine(t, true, 2)

	for _, key := range []string{"a", "b"} {
		res, err := source.PutWithExpiration(&spb.PutWithExpirationRequest{
			Request:         &pb.PutRequest{Key: key, Data: []byte("value")},
			ExpiresAtUnixMs: 10_000,
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put: %v, %v", res, err)
		}

		out, err := source.ReadOutbox()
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

	before, err := source.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	req := &spb.ExpireRequest{CutoffUnixMs: 10_000, Limit: 10}
	if _, err := source.Expire(req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected full-outbox rejection, got %v", err)
	}

	after, err := source.Checkpoint()
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("rejected expiration changed Store or outbox", err)
	}
	if source.outboxPending.Load() != 1 {
		t.Fatal("rejected expiration changed outbox metric")
	}

	out, err := source.ReadOutbox()
	if err != nil || out.Entry == nil {
		t.Fatalf("read outbox: %v, %v", out, err)
	}
	if _, err := source.AckOutbox(&rpb.AckOutboxRequest{
		Id: out.Entry.Id,
	}); err != nil {
		t.Fatal(err)
	}

	res, err := source.Expire(req)
	if err != nil || len(res.GetExpiredKeys()) != 2 {
		t.Fatalf("retry: %v, %v", res, err)
	}
	if source.s.Peek("a", 0).Status != store.GetMiss ||
		source.s.Peek("b", 0).Status != store.GetMiss {
		t.Fatal("retry did not remove expired keys")
	}
	if source.replication.Pending() != 2 ||
		source.outboxPending.Load() != 2 {
		t.Fatal("retry did not enqueue both TTL deletions")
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
