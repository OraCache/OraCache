package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/mutation"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestIdempotencyPolicyMatchesExistingSinglePartitionGroups(t *testing.T) {
	s, err := store.New(store.Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	cfg := s.Config()
	legacy, err := json.Marshal(struct {
		Idempotency json.RawMessage
		Store       store.Config
		Replication replication.Config
		Wire        int64
	}{
		json.RawMessage(`{"Enabled":true,"PartitionCount":1,"MaxBytes":8388608}`),
		cfg, replication.Config{}, shardraft.DefaultMaxWireBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("idempotency_v1/write-fields:%x", sha256.Sum256(legacy))
	got, budget, err := (IdempotencyConfig{Enabled: true}).policy(0, cfg, replication.Config{}, false)
	if err != nil || budget != 8<<20 || got != want {
		t.Fatalf("policy = %s, budget = %d, error = %v, want %s and 8 MiB", got, budget, err, want)
	}
}

func TestIdempotentPutReplaysAfterCheckpoint(t *testing.T) {
	newMachine := func() *StateMachine {
		s, err := store.New(store.Config{})
		if err != nil {
			t.Fatal(err)
		}
		return NewStateMachine(s, &replication.State{})
	}
	m := newMachine()
	zero := uint64(0)
	req := &pb.PutRequest{IdempotencyKey: new("create"), Key: "key", Data: []byte("value"), ExpectedRev: &zero}
	first, err := m.ApplyIdempotent(req, 0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := newMachine()
	if err := restored.Restore(snapshot); err != nil {
		t.Fatal(err)
	}
	replay, err := restored.ApplyIdempotent(req, 0, 4096)
	if err != nil || !proto.Equal(replay, first) || first.(*pb.PutResponse).Rev != 1 {
		t.Fatalf("first = %v, replay = %v, error = %v", first, replay, err)
	}
}

func TestFrozenCheckpointKeepsIdempotencyAndOutboxAtCapturedIndex(t *testing.T) {
	m := replicationMachine(t, true, 10)
	req := &pb.PutRequest{IdempotencyKey: new("first"), Key: "first", Data: []byte("value"), ExpectedRev: new(uint64)}
	first, err := m.ApplyIdempotent(req, 0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	encode := m.CaptureCheckpoint()
	m.ExpireIdempotencyRecords(mutation.RetentionSeconds + 1)
	if _, err := m.ApplyIdempotent(&pb.PutRequest{IdempotencyKey: new("later"), Key: "later"}, mutation.RetentionSeconds+1, 4096); err != nil {
		t.Fatal(err)
	}

	var snapshot bytes.Buffer
	if err := encode(t.Context(), &snapshot); err != nil {
		t.Fatal(err)
	}

	restored := replicationMachine(t, true, 10)
	if err := restored.Restore(snapshot.Bytes()); err != nil {
		t.Fatal(err)
	}
	replay, err := restored.ApplyIdempotent(req, 0, 4096)
	if err != nil || !proto.Equal(replay, first) {
		t.Fatalf("replayed result = %v, want %v; error = %v", replay, first, err)
	}
	if restored.replication.Pending("b") != 1 || restored.s.Peek("later", 0).Status != store.GetMiss {
		t.Fatal("snapshot includes changes after capture or a replay added an outbox event")
	}
}

func TestIdempotentReplayBypassesFullRegistry(t *testing.T) {
	m := replicationMachine(t, true, 1)
	req := &pb.PutRequest{IdempotencyKey: new("onetime"), Key: "k", Data: []byte("one")}
	budget := mutation.RecordCost(13)
	first, err := m.ApplyIdempotent(req, 0, budget)
	if err != nil {
		t.Fatal(err)
	}
	other := &pb.PutRequest{IdempotencyKey: new("new"), Key: "other"}
	if _, err := m.ApplyIdempotent(other, 0, budget); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("new mutation with full registry: %v", err)
	}
	replay, err := m.ApplyIdempotent(req, 0, budget)
	if err != nil || !proto.Equal(replay, first) {
		t.Fatalf("replay = %v, %v; first %v", replay, err, first)
	}
	variants := []proto.Message{
		&pb.PutRequest{IdempotencyKey: new("onetime"), Key: "k", Data: []byte("different")},
		&pb.PutRequest{IdempotencyKey: new("onetime"), Key: "k", Data: []byte("one"), ExpectedRev: new(uint64)},
		&pb.DeleteRequest{IdempotencyKey: new("onetime"), Key: "k"},
	}
	for _, req := range variants {
		_, err := m.ApplyIdempotent(req, 0, budget)
		s := status.Convert(err)
		if s.Code() != codes.AlreadyExists || len(s.Details()) != 1 {
			t.Fatalf("ID collision: %v", err)
		}
		info, ok := s.Details()[0].(*errdetails.ErrorInfo)
		if !ok || info.Reason != "IDEMPOTENCY_KEY_REUSED" {
			t.Fatalf("ID collision detail = %v", s.Details())
		}
	}
}

func TestIdempotentBatchAdmissionAndOrderedReplay(t *testing.T) {
	m1, m2 := replicationMachine(t, true, 3), replicationMachine(t, true, 3)
	zero := uint64(0)
	req := &pb.BatchPutRequest{IdempotencyKey: new("batch"), Items: []*pb.PutRequest{
		{Key: "k", Data: []byte("first"), ExpectedRev: &zero},
		{Key: "k", Data: []byte("conflict"), ExpectedRev: &zero},
		{Key: "k", Data: []byte("last")},
	}}
	var snapshots [][]byte
	for _, m := range []*StateMachine{m1, m2} {
		if _, err := m.Put(t.Context(), &pb.PutRequest{Key: "outbox-blocker"}); err != nil {
			t.Fatal(err)
		}
		before, err := m.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.ApplyIdempotent(req, 0, mutation.RecordCost(45)-1); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("got %v for batch without reservation", err)
		}
		after, err := m.Checkpoint()
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("denied batch changed checkpoint, err %v", err)
		}
		if _, err := m.AckOutbox(&rpb.AckOutboxRequest{Id: 1, TargetRegion: "b"}); err != nil {
			t.Fatal(err)
		}
		first, err := m.ApplyIdempotent(req, 0, 4096)
		if err != nil {
			t.Fatal(err)
		}
		want := &pb.BatchPutResponse{Items: []*pb.PutResponse{
			{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 2},
			{Status: pb.PutStatus_PUT_STATUS_CONFLICT, Rev: 2},
			{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 3},
		}}
		if !proto.Equal(first, want) {
			t.Fatalf("ordered result = %v, want %v", first, want)
		}
		replayReq := proto.CloneOf(req)
		replayReq.Items[0].Hints = &pb.RoutingHints{PreferRegion: "elsewhere"}
		replay, err := m.ApplyIdempotent(replayReq, 0, 4096)
		if err != nil || !proto.Equal(replay, want) || m.replication.Pending("b") != 2 {
			t.Fatalf("batch replay = %v, %v; outbox %d", replay, err, m.replication.Pending("b"))
		}
		replayReq.Items[0], replayReq.Items[2] = replayReq.Items[2], replayReq.Items[0]
		if _, err := m.ApplyIdempotent(replayReq, 0, 4096); status.Code(err) != codes.AlreadyExists {
			t.Fatalf("different order accepted: %v", err)
		}
		snapshot, err := m.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, snapshot)
	}
	if !bytes.Equal(snapshots[0], snapshots[1]) {
		t.Fatal("replicas produced different checkpoints")
	}
}

func TestIdempotentRetentionStartsOnceAndOnlyCommittedExpiryDropsRecord(t *testing.T) {
	m := replicationMachine(t, true, 10)
	req := &pb.PutRequest{IdempotencyKey: new("expiring"), Key: "key"}
	first, err := m.ApplyIdempotent(req, 10, 4096)
	if err != nil {
		t.Fatal(err)
	}
	const expires = 10 + mutation.RetentionSeconds + 1
	for _, clock := range []uint64{9, expires - 1, expires + 100} {
		m.ExpireIdempotencyRecords(expires - 1)
		replay, err := m.ApplyIdempotent(req, clock, 4096)
		if err != nil || !proto.Equal(replay, first) {
			t.Fatalf("before committed expiry, command clock %d: %v, %v", clock, replay, err)
		}
	}
	m.ExpireIdempotencyRecords(expires)
	replayed, err := m.ApplyIdempotent(req, expires, 4096)
	if err != nil || replayed.(*pb.PutResponse).Rev != first.(*pb.PutResponse).Rev+1 {
		t.Fatalf("on expiry boundary: %v, %v", replayed, err)
	}
}

func TestIdempotentDeleteReplaysOriginalEffectAfterKeyReturns(t *testing.T) {
	m := replicationMachine(t, true, 10)
	if _, err := m.Put(t.Context(), &pb.PutRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	req := &pb.DeleteRequest{IdempotencyKey: new("delete"), Key: "k"}
	first, err := m.ApplyIdempotent(req, 1, 4096)
	if err != nil || first.(*pb.DeleteResponse).Status != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("first: %v, %v", first, err)
	}
	if _, err := m.Put(t.Context(), &pb.PutRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	replay, err := m.ApplyIdempotent(req, 1, 4096)
	if err != nil || !proto.Equal(first, replay) || m.s.Peek("k", 0).LatestRev != 2 || m.replication.Pending("b") != 3 {
		t.Fatalf("replay: %v, %v", replay, err)
	}
}

func TestIdempotentStoresConflictAndTooLarge(t *testing.T) {
	m := replicationMachine(t, true, 10)
	previous := uint64(99)
	reqs := []*pb.PutRequest{
		{IdempotencyKey: new("conflicted"), Key: "key", ExpectedRev: &previous},
		{IdempotencyKey: new("oversized"), Key: "key", Data: make([]byte, store.DefaultMaxValueBytes+1)},
	}
	want := []pb.PutStatus{pb.PutStatus_PUT_STATUS_CONFLICT, pb.PutStatus_PUT_STATUS_TOO_LARGE}
	for i, req := range reqs {
		first, err := m.ApplyIdempotent(req, 0, 4096)
		if err != nil || first.(*pb.PutResponse).Status != want[i] {
			t.Fatalf("original outcome: %v, %v", first, err)
		}
		if _, err := m.Put(t.Context(), &pb.PutRequest{Key: "key"}); err != nil {
			t.Fatal(err)
		}
		replay, err := m.ApplyIdempotent(req, 0, 4096)
		if err != nil || !proto.Equal(replay, first) {
			t.Fatalf("original %v; replay %v, %v", first, replay, err)
		}
	}
}

func TestIdempotencyUpgradeRestoresRawStoreAndFormat2(t *testing.T) {
	original := replicationMachine(t, true, 10)
	if _, err := original.Put(t.Context(), &pb.PutRequest{Key: "legacy", Data: []byte("value")}); err != nil {
		t.Fatal(err)
	}
	raw, err := original.s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	format2, err := original.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	legacyRaw := bytes.Replace(raw, []byte(`"format":4`), []byte(`"format":1`), 1)
	for i, checkpoint := range [][]byte{legacyRaw, format2} {
		restored := replicationMachine(t, true, 10)
		if err := restored.Restore(checkpoint); err != nil {
			t.Fatal(err)
		}
		if got := restored.s.Peek("legacy", 0); string(got.Version.Data) != "value" || got.LatestRev != 1 {
			t.Fatalf("legacy data was lost: %v", got)
		}
		if restored.replication.Pending("b") != uint64(i) {
			t.Fatalf("checkpoint %d restored wrong outbox", i)
		}
	}
}

// Retrying an expired Put uses the saved reply rather than refreshing the TTL
// or writing another replication event.
func TestIdempotentTTLReplayAfterExpiration(t *testing.T) {
	m := replicationMachine(t, true, 10)
	req := &pb.PutRequest{IdempotencyKey: new("ttl-retry"), Key: "ttl-key"}
	apply := func(deadline int64) (proto.Message, error) {
		return m.ApplyIdempotent(&spb.PutWithExpirationRequest{Request: req, ExpiresAtUnixMs: deadline}, 0, 4096)
	}
	first, err := apply(1000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Expire(&spb.ExpireRequest{CutoffUnixMs: 1000, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	pending := m.replication.Pending("b")
	replay, err := apply(2000)
	if err != nil || !proto.Equal(replay, first) || m.replication.Pending("b") != pending ||
		m.s.Peek(req.Key, 0).Status != store.GetMiss {
		t.Fatalf("TTL replay changed state: first=%v, replay=%v, err=%v", first, replay, err)
	}
}
