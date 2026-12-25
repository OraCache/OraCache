package replication

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewState(t *testing.T) {
	for _, tt := range []struct {
		name      string
		rc        Config
		wantError bool
	}{
		{name: "disabled"},
		{name: "source defaults", rc: Config{TargetRegions: []string{"b"}}},
		{name: "source explicit limit", rc: Config{TargetRegions: []string{"b"}, OutboxLimit: 2}},
		{name: "source explicit read lag limit", rc: Config{TargetRegions: []string{"b"}, OutboxLimit: 10, ReadLagLimit: 3}},
		{name: "read limit exceeds outbox limit", rc: Config{OutboxLimit: 3, ReadLagLimit: 4}, wantError: true},
		{name: "several targets", rc: Config{TargetRegions: []string{"d", "b", "c"}}},
		{name: "duplicate target", rc: Config{TargetRegions: []string{"b", "b"}}, wantError: true},
		{name: "empty target", rc: Config{TargetRegions: []string{"b", ""}}, wantError: true},
		{name: "destination", rc: Config{SourceRegion: "b", SourceGroupID: "b/0/1"}},
		{name: "negative limit", rc: Config{OutboxLimit: -1}, wantError: true},
		{name: "negative bytes limit", rc: Config{OutboxBytesLimit: -1}, wantError: true},
		{name: "target is own region", rc: Config{TargetRegions: []string{"a"}}, wantError: true},
		{name: "both directions", rc: Config{TargetRegions: []string{"b"}, SourceRegion: "c", SourceGroupID: "c/0/1"}, wantError: true},
		{name: "outgoing with source group", rc: Config{TargetRegions: []string{"b"}, SourceGroupID: "b/0/1"}, wantError: true},
		{name: "missing source group", rc: Config{SourceRegion: "b"}, wantError: true},
		{name: "missing source region", rc: Config{SourceGroupID: "b/0/1"}, wantError: true},
		{name: "source is own region", rc: Config{SourceRegion: "a", SourceGroupID: "a/0/other"}, wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := StateOptions{Region: "a", ShardID: 3, GroupID: "a/3/1", Config: tt.rc}
			state, err := NewState(cfg)
			if (err != nil) != tt.wantError {
				t.Fatalf("unexpected validation result: %v", err)
			}
			if tt.wantError {
				return
			}
			wantConfig := tt.rc
			if wantConfig.OutboxLimit == 0 {
				wantConfig.OutboxLimit = 10000
			}
			if wantConfig.OutboxBytesLimit == 0 {
				wantConfig.OutboxBytesLimit = DefaultOutboxBytesLimit
			}
			if wantConfig.ReadLagLimit == 0 {
				wantConfig.ReadLagLimit = max(1, wantConfig.OutboxLimit/2)
			}
			wantConfig.TargetRegions = slices.Clone(wantConfig.TargetRegions)
			slices.Sort(wantConfig.TargetRegions)
			if !reflect.DeepEqual(state.data.Identity.Config, wantConfig) {
				t.Fatalf("config = %+v, want %+v", state.data.Identity.Config, wantConfig)
			}
			if state.data.NextID != 0 || state.data.AppliedID != 0 || len(state.data.Outbox) != 0 ||
				len(state.data.AckedIDs) != len(wantConfig.TargetRegions) {
				t.Fatal("new replication state is not empty")
			}
			if len(tt.rc.TargetRegions) != 0 || tt.rc.SourceRegion != "" {
				if state.data.Identity.Region != cfg.Region || state.data.Identity.ShardID != cfg.ShardID || state.data.Identity.GroupID != cfg.GroupID {
					t.Fatalf("wrong identity: %+v", state.data.Identity)
				}
			}
		})
	}
}

func TestStateQueueOwnsEventsAndChecksSequence(t *testing.T) {
	s, err := NewState(StateOptions{Region: "a", GroupID: "a/0/1", Config: Config{TargetRegions: []string{"b"}, OutboxLimit: 1}})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("first")
	version := int64(0)
	if err := s.EnqueuePut("k", 1, payload, &version, nil, nil); err != nil {
		t.Fatal(err)
	}
	version = 1
	payload[0] = 'X'
	entry, err := s.Peek("b")
	if err != nil {
		t.Fatal(err)
	}
	entry.Id, entry.Key = 99, "changed"
	entry.Versions[0].Data[0] = 'Y'
	if v := entry.Versions[0].Version; v == nil || *v != 0 {
		t.Fatal("lost explicit version zero", entry)
	}
	*entry.Versions[0].Version = 2
	if err := s.Acknowledge("b", 2, 0); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	entry, err = s.Peek("b")
	if err != nil || entry.Id != 1 || entry.Key != "k" || string(entry.Versions[0].Data) != "first" {
		t.Fatal(entry, err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored, err := s.Restored(data)
	if err != nil {
		t.Fatal(err)
	}
	entry, err = restored.Peek("b")
	if err != nil || entry.Versions[0].Version == nil || *entry.Versions[0].Version != 0 {
		t.Fatal("checkpoint did not preserve the original source version", entry, err)
	}
	if err := restored.Acknowledge("b", 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := restored.Acknowledge("b", 1, 0); err != nil {
		t.Fatal(err)
	}
	entry, err = s.Peek("b")
	if err != nil || entry == nil {
		t.Fatal("restored state shares queue with original", err)
	}
	if err := restored.CanWrite(); err != nil {
		t.Fatal(err)
	}
	restored.Enqueue("next", pb.Mutation_MUTATION_DELETE, 0, nil)
	entry, err = restored.Peek("b")
	if err != nil || entry.Id != 2 {
		t.Fatal(entry, err)
	}
	// Even an empty, fully acknowledged queue cannot wrap its sequence to zero.
	if err := restored.Acknowledge("b", 2, 0); err != nil {
		t.Fatal(err)
	}
	restored.data.NextID = math.MaxUint64
	restored.data.AckedIDs["b"] = math.MaxUint64
	if err := restored.CanWrite(); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
}

func TestOutboxRetainsEntriesUntilEveryTargetAcknowledges(t *testing.T) {
	s, err := NewState(StateOptions{Region: "a", GroupID: "a/0/1", Config: Config{
		TargetRegions: []string{"c", "b"}, OutboxLimit: 2,
	}})
	if err != nil {
		t.Fatal(err)
	}
	s.Enqueue("key", pb.Mutation_MUTATION_PUT, 1, []byte("value"))
	s.Enqueue("key", pb.Mutation_MUTATION_DELETE, 0, nil)
	for _, id := range []uint64{1, 2, 1} {
		if err := s.Acknowledge("c", id, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Acknowledge("", 1, 0); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ambiguous ACK: %v", err)
	}
	if entry, err := s.Peek("c"); err != nil || entry != nil {
		t.Fatalf("caught-up target: %v, %v", entry, err)
	}
	if entry, err := s.Peek("b"); err != nil || entry.GetId() != 1 {
		t.Fatalf("lagging target: %v, %v", entry, err)
	}
	if !s.ReadPaused("b") || s.ReadPaused("c") || len(s.data.Outbox) != 2 {
		t.Fatal("only lagging target should be paused and retain the outbox")
	}
	frozen := s.Frozen()
	if err := s.Acknowledge("b", 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.CanWrite(); err != nil {
		t.Fatal(err)
	}
	s.Enqueue("new", pb.Mutation_MUTATION_PUT, 2, nil)
	if entry, err := s.Peek("c"); err != nil || entry.GetId() != 3 {
		t.Fatalf("new entry for caught-up target: %v, %v", entry, err)
	}
	data, err := frozen.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored, err := s.Restored(data)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Pending("b") != 2 || restored.Pending("c") != 0 {
		t.Fatalf("snapshot did not preserve independent cursors: %+v", restored.data.AckedIDs)
	}
}

func TestSnapshotPinCanExpireAndRestartWithoutReleasingReads(t *testing.T) {
	s, err := NewState(StateOptions{Region: "a", GroupID: "a/0/1", Config: Config{
		TargetRegions: []string{"b"}, OutboxLimit: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	write := func() { s.Enqueue("key", pb.Mutation_MUTATION_DELETE, 0, nil) }
	write()
	write()
	first, err := s.BeginResync("b", 0)
	if err != nil || first.GetPosition() != 2 {
		t.Fatal(first, err)
	}
	write()
	write()
	if err := s.ConfirmSnapshot("b", first); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("confirmation from expired snapshot: %v", err)
	}
	second, err := s.BeginResync("b", first.Generation)
	if err != nil || second.GetPosition() != 4 || second.GetGeneration() <= first.Generation {
		t.Fatal(second, err)
	}
	write()
	saved, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.Restored(saved)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ConfirmSnapshot("b", second); err != nil || !s.ReadPaused("b") {
		t.Fatalf("installed snapshot still needs the tail: %v", err)
	}
	event, err := s.Peek("b")
	if err != nil || event.GetId() != 5 {
		t.Fatal(event, err)
	}
	if err := s.Acknowledge("b", 5, first.Generation); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ACK from expired generation: %v", err)
	}
	if err := s.Acknowledge("b", 5, second.Generation); err != nil || s.ReadPaused("b") {
		t.Fatalf("ready after catch-up: %v", err)
	}
}

func TestReadPausePrecedesSnapshotAtOutboxLimit(t *testing.T) {
	s, err := NewState(StateOptions{Region: "a", GroupID: "a/0/1", Config: Config{
		TargetRegions: []string{"b", "c"}, ReadLagLimit: 2, OutboxLimit: 4,
	}})
	if err != nil {
		t.Fatal(err)
	}
	write := func() {
		t.Helper()
		s.Enqueue("key", pb.Mutation_MUTATION_DELETE, 0, nil)
		if err := s.Acknowledge("c", s.data.NextID, 0); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 5; id++ {
		write()
		if s.ReadPaused("b") != (id >= 2) || s.NeedsSnapshot("b") != (id > 4) {
			t.Fatalf("unexpected state at lag %d: %+v", id, s.data.Sync["b"])
		}
		if s.ReadPaused("c") || s.NeedsSnapshot("c") {
			t.Fatal("caught-up region should continue serving reads")
		}
	}
	if len(s.data.Outbox) != 0 {
		t.Fatal("only the caught-up recipient should retain the outbox")
	}
	point, err := s.BeginResync("b", 0)
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		write()
	}
	if err := s.ConfirmSnapshot("b", point); err != nil {
		t.Fatalf("snapshot tail fits the outbox budget: %v", err)
	}
	entry, err := s.Peek("b")
	if err != nil || entry.GetId() != point.Position+1 {
		t.Fatalf("catch-up keeps the tail up to the outbox limit: %v, %v", entry, err)
	}
}

func TestOutboxByteLimitKeepsFastTargetAndExpiresSnapshotTail(t *testing.T) {
	const key = "line\n<>&\"\\é\u2028"
	payload := []byte{1, 2, 3, 4}
	// Set the exact JSON size of one entry as the budget. Its key requires
	// JSON escaping and its value requires padded base64.
	encoded, err := json.Marshal([]outboxItem{{ID: 1, Key: key, Mutation: pb.Mutation_MUTATION_PUT, Rev: 1, Data: payload}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewState(StateOptions{Region: "a", GroupID: "a/0/1", Config: Config{
		TargetRegions: []string{"b", "c"}, OutboxBytesLimit: int64(len(encoded)),
	}})
	if err != nil {
		t.Fatal(err)
	}
	write := func(id uint64) {
		t.Helper()
		if err := s.CanWrite(); err != nil {
			t.Fatal(err)
		}
		s.Enqueue(key, pb.Mutation_MUTATION_PUT, id, payload)
		entry, err := s.Peek("c")
		if err != nil || entry.GetId() != id {
			t.Fatalf("caught-up target lost entry %d: %v, %v", id, entry, err)
		}
		if err := s.Acknowledge("c", id, 0); err != nil {
			t.Fatal(err)
		}
	}
	write(1)
	if s.NeedsSnapshot("b") {
		t.Fatal("entry that exactly fits the budget forced a snapshot")
	}
	write(2)
	if !s.NeedsSnapshot("b") || !s.ReadPaused("b") || len(s.data.Outbox) != 0 {
		t.Fatal("lagging target still retains the outbox")
	}
	point, err := s.BeginResync("b", 0)
	if err != nil {
		t.Fatal(err)
	}
	write(3)
	if !s.SnapshotPinned("b", point.Generation) {
		t.Fatal("snapshot pin expired with a tail that fits the budget")
	}
	write(4)
	if err := s.ConfirmSnapshot("b", point); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("snapshot with an over-budget tail was accepted: %v", err)
	}
}

func TestRestoreEnforcesOutboxByteLimit(t *testing.T) {
	opts := StateOptions{Region: "a", GroupID: "a/0/1", Config: Config{TargetRegions: []string{"b", "c"}}}
	s, err := NewState(opts)
	if err != nil {
		t.Fatal(err)
	}
	s.Enqueue("key", pb.Mutation_MUTATION_PUT, 1, make([]byte, 1024))
	s.Enqueue("key", pb.Mutation_MUTATION_DELETE, 0, nil)
	if err := s.Acknowledge("c", 1, 0); err != nil {
		t.Fatal(err)
	}
	data := s.data
	data.Identity.Config.OutboxBytesLimit = 0 // checkpoint from before the byte limit
	encoded, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	opts.Config.OutboxBytesLimit = 80
	s, err = NewState(opts)
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.Restored(encoded)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := s.Peek("c")
	if err != nil || entry.GetId() != 2 || !s.NeedsSnapshot("b") || len(s.data.Outbox) != 1 {
		t.Fatalf("expected restore to retain only the fast target's tail: %v, %v, %+v", entry, err, s.data)
	}
	encoded, err = s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.Restored(encoded)
	if err != nil {
		t.Fatal(err)
	}
	s.Enqueue("key", pb.Mutation_MUTATION_DELETE, 0, nil)
	if !s.NeedsSnapshot("c") || len(s.data.Outbox) != 0 {
		t.Fatal("restored outbox entries did not count against the byte limit")
	}
}

func TestStateApplyAdvancesOnlyAfterSuccessfulCallback(t *testing.T) {
	s, err := NewState(StateOptions{Region: "b", GroupID: "b/0/1", Config: Config{SourceRegion: "a", SourceGroupID: "a/0/1"}})
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.ReplicateRequest{SourceRegion: "a", TargetRegion: "b", StreamId: "a/0/1", Entry: &pb.Entry{Id: 1, Key: "k"}}
	before, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(req, func(*pb.Entry) error { return fmt.Errorf("store refused replacement") }); err == nil {
		t.Fatal("lost callback error")
	}
	after, err := s.Checkpoint()
	if err != nil || string(before) != string(after) {
		t.Fatal("failed apply changed position", err)
	}
	calls := 0
	apply := func(*pb.Entry) error { calls++; return nil }
	response, err := s.Apply(req, apply)
	if err != nil || response.GetAppliedId() != 1 {
		t.Fatal(response, err)
	}
	response, err = s.Apply(req, apply)
	if err != nil || response.GetAppliedId() != 1 || calls != 1 {
		t.Fatal("duplicate reapplied", response, err, calls)
	}
	req.Entry.Id = 3
	if _, err := s.Apply(req, apply); status.Code(err) != codes.FailedPrecondition || calls != 1 {
		t.Fatal("gap reached callback", err, calls)
	}
}

func TestEnqueuePutIsAtomicOnAdmissionFailure(t *testing.T) {
	for _, tt := range []struct {
		name           string
		evicted        []string
		nearExhaustion bool
		code           codes.Code
	}{
		{name: "invalid key", evicted: []string{"a", ""}, code: codes.InvalidArgument},
		{name: "sequence", evicted: []string{"a"}, nearExhaustion: true, code: codes.ResourceExhausted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, err := NewState(StateOptions{Region: "a", GroupID: "a/0/1", Config: Config{TargetRegions: []string{"b"}, OutboxLimit: 3}})
			if err != nil {
				t.Fatal(err)
			}
			if tt.nearExhaustion {
				s.data.NextID, s.data.AckedIDs["b"] = math.MaxUint64-1, math.MaxUint64-1
			}
			before, err := s.Checkpoint()
			if err != nil {
				t.Fatal(err)
			}
			if err := s.EnqueuePut("new", 1, nil, nil, tt.evicted, nil); status.Code(err) != tt.code {
				t.Fatalf("EnqueuePut returned %v, want %v", err, tt.code)
			}
			after, err := s.Checkpoint()
			if err != nil || string(before) != string(after) {
				t.Fatal("failed enqueue changed outbox or sequence", err)
			}
		})
	}
}
