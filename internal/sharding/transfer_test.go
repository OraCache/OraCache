package sharding

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	rpb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/mutation"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func testMachines(t *testing.T) (*machine, *machine, *spb.Transfer) {
	t.Helper()
	return transferPair(t, store.Config{}, 0)
}

func transferPair(t *testing.T, cfg store.Config, limit int) (*machine, *machine, *spb.Transfer) {
	t.Helper()
	group := func(shard string) *machine {
		t.Helper()
		data, err := store.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return NewMachine(data, &spb.Group{GroupId: "a" + shard, ShardId: shard, Region: "a", MasterRegion: "a", TargetRegion: "b"}, limit, nil)
	}
	src, dst := group("1"), group("2")
	src.slots[0] = slot{epoch: 1, live: src.emptyBucket()}
	return src, dst, &spb.Transfer{Id: 1, Bucket: 0, From: &spb.Route{GroupId: "a1", ShardId: "1", Epoch: 1}, To: &spb.Route{GroupId: "a2", ShardId: "2", Epoch: 2}}
}

func apply(t *testing.T, m *machine, req *spb.Command) *spb.Result {
	t.Helper()
	r, err := m.ApplyBucket(req)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func step(t *testing.T, m *machine, tr *spb.Transfer, phase spb.Control_Step, j *spb.Journal) *spb.Result {
	t.Helper()
	return apply(t, m, controlCommand(tr, phase, j, 0))
}

func write(route *spb.Route, data []byte) *spb.Command {
	return &spb.Command{Route: route, Request: &spb.Command_Put{Put: &pb.PutRequest{Key: keyIn(0), Data: data}}}
}

func roundTrip(t *testing.T, m *machine) *machine {
	t.Helper()
	p, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	data, err := store.New(m.data.Config())
	if err != nil {
		t.Fatal(err)
	}
	n := &machine{machineConfig: m.machineConfig}
	n.data, n.pendingCount = data, new(atomic.Int64)
	if err = n.Restore(p); err != nil {
		t.Fatal(err)
	}
	// Byte counters are local and must agree with the restored protobuf state.
	if m.receiptBytes != n.receiptBytes {
		t.Fatal("incorrect receipt size")
	}
	if m.changeBytes != n.changeBytes || n.changeBytes != proto.Size(&spb.Journal{Changes: n.export.GetChanges()}) {
		t.Fatal("incorrect export journal size")
	}
	checkPending := func(before, after *bucket) {
		t.Helper()
		if before != nil && (after == nil || before.pendingBytes != after.pendingBytes ||
			after.pendingBytes != proto.Size(&spb.Stream{Pending: after.stream.Pending})) {
			t.Fatal("incorrect pending event size")
		}
	}
	checkPending(m.staging, n.staging)
	for id := range m.slots {
		checkPending(m.slots[id].live, n.slots[id].live)
	}
	again, err := n.Checkpoint()
	if err != nil || !bytes.Equal(again, p) {
		t.Fatalf("checkpoint mismatch: %v", err)
	}
	return n
}

func TestMemoryNetworkRejectsIncompatibleVoters(t *testing.T) {
	network := shardraft.NewMemoryNetwork()
	identity := &spb.Group{GroupId: "group", Region: "a", ShardId: "0", MasterRegion: "a", TargetRegion: "b"}
	register := func(id uint64, limits store.Config, outbox int, wire int64) error {
		t.Helper()
		data, err := store.New(limits)
		if err != nil {
			t.Fatal(err)
		}
		n, err := shardraft.NewInstance(shardraft.Config{
			RegionID: "a", GroupID: identity.GroupId, PeerID: id, Peers: []shardraft.Peer{{ID: 1}, {ID: 2}}, MaxWireBytes: wire,
		}, NewMachine(data, identity, outbox, nil), network)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { n.Close() })
		return network.Register(n)
	}
	if err := register(1, store.Config{}, 2, 0); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		config store.Config
		limit  int
	}{
		{store.Config{}, 1},
		{store.Config{MaxVersions: 1}, 2},
		{store.Config{StaleVersionPolicy: store.KeepHistory}, 2},
		{store.Config{MaxBytes: 12 << 10}, 2},
		{store.Config{MaxValueBytes: 1024}, 2},
	} {
		if err := register(2, tc.config, tc.limit, 0); err == nil {
			t.Fatalf("registered incompatible voter: %+v", tc)
		}
	}
	if err := register(2, store.Config{}, 2, shardraft.DefaultMaxWireBytes-1); err == nil {
		t.Fatal("registered voter with a different wire limit")
	}
	if err := register(2, store.Config{MaxVersions: store.DefaultMaxVersions}, 2, shardraft.DefaultMaxWireBytes); err != nil {
		t.Fatalf("equivalent configuration: %v", err)
	}
}

func TestTransferKeepsTouchesAndProtectedReplies(t *testing.T) {
	src, dst, tr := testMachines(t)
	src.receiptLimit = 2 * mutation.RecordCost(13)
	dst.receiptLimit = src.receiptLimit
	dst.slots[1] = slot{epoch: 1, live: dst.emptyBucket()}
	dst.ExpireIdempotencyRecords(600) // destination logical clock is far ahead
	seed := write(tr.From, []byte("seed"))
	seed.ExpiresAtUnixMs = 100
	seed.GetPut().IdempotencyKey = new("seed")
	first, err := src.ApplyIdempotent(seed, 0, src.receiptLimit)
	if err != nil {
		t.Fatal(err)
	}
	rev := first.(*spb.Result).Put.Rev
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	key := seed.GetPut().Key
	touch := &rpb.TouchBatchRequest{ExpiresAtUnixMs: 300, Touches: []*rpb.KeyTouch{{Key: key, ObservedRev: rev}}}
	if _, err := src.TouchBatch(touch); err != nil {
		t.Fatal(err)
	}
	cond := &pb.PutRequest{Key: key, ExpectedRev: new(uint64(0)), IdempotencyKey: new("conflict")}
	rejected, err := src.ApplyIdempotent(cond, 0, src.receiptLimit)
	if err != nil || rejected.(*pb.PutResponse).Status != pb.PutStatus_PUT_STATUS_CONFLICT {
		t.Fatal(rejected, err)
	}
	src = roundTrip(t, src)
	tail := step(t, src, tr, spb.Control_SEAL, nil).Journal
	touch.ExpiresAtUnixMs = 500
	if _, err := src.TouchBatch(touch); err != nil {
		t.Fatal(err)
	}
	step(t, dst, tr, spb.Control_IMPORT, tail)
	dst = roundTrip(t, dst)
	if _, err := dst.TouchBatch(touch); !errors.Is(err, switching) {
		t.Fatalf("reserved import accepted touch: %v", err)
	}
	unrelated := &pb.PutRequest{Key: keyIn(1), IdempotencyKey: new("other")}
	if _, err := dst.ApplyIdempotent(unrelated, 600, dst.receiptLimit); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("new write consumed reserved registry capacity: %v", err)
	}
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	step(t, src, tr, spb.Control_CLEANUP, nil)
	if src.HasIdempotencyRecords() {
		t.Fatal("cleanup retained source receipts")
	}
	dst = roundTrip(t, dst)
	expire := func(cutoff int64, want int) {
		t.Helper()
		out, err := dst.Expire(&rpb.ExpireRequest{CutoffUnixMs: cutoff, Limit: 10})
		if err != nil || len(out.GetExpiredKeys()) != want {
			t.Fatalf("expiry at %d: %v %v", cutoff, out, err)
		}
	}
	expire(299, 0)
	expire(300, 1)
	if pending := dst.slots[0].live.stream.Pending; len(pending) != 2 || !pending[1].Delete || pending[1].Sequence != 2 {
		t.Fatal("missing replicated TTL delete", pending)
	}
	dst.ExpireIdempotencyRecords(600 + mutation.RetentionSeconds)
	seed.Route = tr.To
	seed.ExpiresAtUnixMs = 900
	if replay, err := dst.ApplyIdempotent(seed, 900, dst.receiptLimit); err != nil || !proto.Equal(replay, first) {
		t.Fatal("snapshot replay", replay, err)
	}
	if replay, err := dst.ApplyIdempotent(cond, 900, dst.receiptLimit); err != nil || !proto.Equal(replay, rejected) {
		t.Fatal("tail replay", replay, err)
	}
	if dst.data.Stats().Keys != 0 {
		t.Fatal("retry resurrected expired data")
	}
	dst.ExpireIdempotencyRecords(601 + mutation.RetentionSeconds)
	if dst.HasIdempotencyRecords() {
		t.Fatal("receipts did not expire")
	}
}

func TestProtectedBatchRollsBackOnOutboxPressure(t *testing.T) {
	m, _ := streamPair(t, store.Config{MaxBytes: 500, MaxVersions: 2, MaxValueBytes: 256}, 2)
	m.receiptLimit = 4096
	for _, key := range []string{"a", "b", "c"} {
		putEvent(t, m, key, []byte("old"))
		acknowledge(t, m, key, 1, 1)
	}
	req := &rpb.BatchPutWithExpirationRequest{ExpiresAtUnixMs: 100, Request: &pb.BatchPutRequest{
		IdempotencyKey: new("protected-batch"),
		Items:          []*pb.PutRequest{{Key: "b", Data: []byte("new")}, {Key: "b", Data: make([]byte, 200)}, {Key: "a"}},
	}}
	before, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.ApplyIdempotent(req, 0, m.receiptLimit); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	after, err := m.Checkpoint()
	if err != nil || !bytes.Equal(before, after) || m.pendingCount.Load() != 0 {
		t.Fatal("partial effects on refusal", err)
	}
	m.limit = 10
	result, err := m.ApplyIdempotent(req, 0, m.receiptLimit)
	if err != nil || result.(*pb.BatchPutResponse).Items[0].Rev != 4 {
		t.Fatal(result, err)
	}
	m = roundTrip(t, m)
	replay, err := m.ApplyIdempotent(req, 0, m.receiptLimit)
	if err != nil || !proto.Equal(replay, result) {
		t.Fatal(replay, err)
	}
	req.Request.Items[0].Data = nil
	if _, err := m.ApplyIdempotent(req, 0, m.receiptLimit); status.Code(err) != codes.AlreadyExists {
		t.Fatal(err)
	}
}

func TestCheckpointRequiresSameReplicationConfig(t *testing.T) {
	src, dst := streamPair(t, store.Config{}, 2)
	for _, original := range []*machine{src, dst} {
		restored := roundTrip(t, original)
		if restored.RaftConfig() != original.RaftConfig() {
			t.Fatal("restore changed replication config")
		}
	}
	putEvent(t, src, "live", []byte("value"))
	otherSrc, otherDst := streamPair(t, store.Config{}, 2)
	reject := func(local, other *machine) {
		t.Helper()
		data, err := other.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		if err := local.Restore(data); err == nil {
			t.Fatal("accepted incompatible replication config")
		}
	}
	otherDst.sourceGroupID = "previous-a0"
	reject(dst, otherDst)
	otherSrc.target = "previous-b"
	reject(src, otherSrc)
	otherSrc.target, otherSrc.limit = src.target, 1
	reject(src, otherSrc)
	if src.data.Peek("live", 0).Status != store.GetHit {
		t.Fatal("failed restore replaced live data")
	}
}

func TestExportCheckpointKeepsOnlyJournal(t *testing.T) {
	src, dst, tr := testMachines(t)
	apply(t, src, write(tr.From, bytes.Repeat([]byte("x"), 10<<10)))
	before, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	first := step(t, src, tr, spb.Control_BEGIN, nil).Journal
	during, err := src.Checkpoint()
	if err != nil || len(during) > len(before)+1024 {
		t.Fatalf("export duplicated bucket: before=%d during=%d err=%v", len(before), len(during), err)
	}
	src = roundTrip(t, src)
	if retry := step(t, src, tr, spb.Control_BEGIN, nil).Journal; !proto.Equal(retry, first) {
		t.Fatal("lost BEGIN response after restore")
	}
	apply(t, src, write(tr.From, []byte("second")))
	apply(t, src, &spb.Command{Route: tr.From, Request: &spb.Command_Ack{Ack: &spb.Ack{Region: "b", Sequence: 1}}})
	src = roundTrip(t, src)
	// Either the original or the retried BEGIN response can arrive first.
	retry := step(t, src, tr, spb.Control_BEGIN, nil).Journal
	tail := step(t, src, tr, spb.Control_SEAL, nil).Journal
	for _, img := range []*spb.Journal{first, retry} {
		next := roundTrip(t, dst)
		step(t, next, tr, spb.Control_IMPORT, img)
		step(t, next, tr, spb.Control_IMPORT, tail)
		step(t, next, tr, spb.Control_ACTIVATE, nil)
		if got := next.data.Peek(keyIn(0), 1); got.Status != store.GetHit || got.LatestRev != 2 || string(next.data.Peek(keyIn(0), 2).Version.Data) != "second" ||
			len(next.slots[0].live.stream.Pending) != 1 || next.slots[0].live.stream.Pending[0].Sequence != 2 {
			t.Fatal("lost or duplicated an event after BEGIN retry")
		}
	}
}

func checkFrozen(t *testing.T, m *machine) func() {
	t.Helper()
	want, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	encode := m.CaptureCheckpoint()
	return func() {
		t.Helper()
		var got bytes.Buffer
		if err := encode(t.Context(), &got); err != nil || !bytes.Equal(got.Bytes(), want) {
			t.Fatalf("later transfer steps changed the frozen checkpoint: %v", err)
		}
	}
}

func TestTransferCheckpointAndOutbox(t *testing.T) {
	src, dst, tr := testMachines(t)
	key := keyIn(0)
	first := apply(t, src, write(tr.From, []byte("one"))).Put.Rev
	snap := step(t, src, tr, spb.Control_BEGIN, nil).Journal
	second := apply(t, src, write(tr.From, []byte("two"))).Put.Rev
	ack := &spb.Command{Route: tr.From, Request: &spb.Command_Ack{Ack: &spb.Ack{Region: "b", Bucket: 0, Sequence: 1}}}
	apply(t, src, ack)
	step(t, dst, tr, spb.Control_IMPORT, snap)
	if _, err := dst.ApplyBucket(write(tr.To, []byte("premature"))); !errors.Is(err, switching) {
		t.Fatalf("visible staging: %v", err)
	}
	if _, err := dst.control(&spb.Control{Transfer: tr, Step: spb.Control_ACTIVATE}); !errors.Is(err, fenced) {
		t.Fatal("activated incomplete staging")
	}
	if err := dst.importTail(&spb.Journal{Position: 1, Sealed: true}); !errors.Is(err, fenced) {
		t.Fatal("accepted journal gap")
	}
	src = roundTrip(t, src)
	batch, err := src.tail(tr)
	if err != nil || len(batch.Journal.Changes) != 2 {
		t.Fatalf("tail %v: %v", batch, err)
	}
	checkExport, checkStaging := checkFrozen(t, src), checkFrozen(t, dst)
	for range 2 {
		step(t, dst, tr, spb.Control_IMPORT, batch.Journal)
	}
	// Trim only the Put, retry that trim, then drain the remaining ACK.
	for _, pos := range []uint64{1, 1, 2} {
		if _, err = src.control(&spb.Control{Step: spb.Control_TRIM, Transfer: tr, Position: pos}); err != nil {
			t.Fatal(err)
		}
		src = roundTrip(t, src)
		if uint64(len(src.export.Changes)) != 2-pos {
			t.Fatalf("unexpected journal after TRIM to %d", pos)
		}
	}
	apply(t, src, &spb.Command{Route: tr.From, Request: &spb.Command_Delete{Delete: &pb.DeleteRequest{Key: key, Rev: first}}})
	final := step(t, src, tr, spb.Control_SEAL, nil).Journal
	if final.Position != 2 || !final.Sealed || len(final.Changes) != 1 {
		t.Fatal("incorrect seal boundary")
	}
	if _, err := src.ApplyBucket(ack); !errors.Is(err, switching) {
		t.Fatal("ack slipped past seal")
	}
	step(t, dst, tr, spb.Control_IMPORT, final)
	dst = roundTrip(t, dst)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	step(t, src, tr, spb.Control_CLEANUP, nil)
	checkExport()
	checkStaging()
	if src.slots[0].live != nil || src.export != nil || dst.staging != nil {
		t.Fatal("transfer retained old state")
	}
	if _, err := src.control(&spb.Control{Transfer: tr, Step: spb.Control_RESUME}); !errors.Is(err, fenced) {
		t.Fatal("late resume succeeded")
	}
	stream := dst.slots[0].live.stream
	if stream.Sequence != 3 || len(stream.Pending) != 2 || stream.Pending[0].Rev != second || !stream.Pending[1].Delete {
		t.Fatalf("outbox: %v", stream)
	}
	// The old ACK arrives again at the new owner. Only a new ACK can trim.
	ack.Route = tr.To
	apply(t, dst, ack)
	if len(stream.Pending) != 2 || stream.Pending[0].Sequence != 2 {
		t.Fatal("duplicate ACK removed a pending event")
	}
	acknowledge(t, dst, key, 2, 2)
	if len(stream.Pending) != 1 || stream.Pending[0].Sequence != 3 || dst.slots[0].live.pendingBytes != pendingSize(stream.Pending...) {
		t.Fatal("failed to trim acknowledged prefix")
	}
}

func TestAbortFencesDelayedProposals(t *testing.T) {
	src, dst, tr := testMachines(t)
	img := step(t, src, tr, spb.Control_BEGIN, nil)
	step(t, dst, tr, spb.Control_IMPORT, img.Journal)
	final := step(t, src, tr, spb.Control_SEAL, nil)
	step(t, src, tr, spb.Control_RESUME, nil)
	step(t, dst, tr, spb.Control_DISCARD, nil)
	if _, err := src.control(&spb.Control{Transfer: tr, Step: spb.Control_SEAL}); err == nil {
		t.Fatal("late seal accepted")
	}
	if _, err := dst.control(&spb.Control{Transfer: tr, Step: spb.Control_IMPORT, Journal: final.Journal}); err == nil {
		t.Fatal("late import accepted")
	}
	if _, err := dst.control(&spb.Control{Transfer: tr, Step: spb.Control_ACTIVATE}); err == nil {
		t.Fatal("late activation accepted")
	}
	apply(t, src, write(tr.From, []byte("after abort")))
}

func TestSealChecksOwnershipFieldsOnly(t *testing.T) {
	src, dst, tr := testMachines(t)
	apply(t, src, write(tr.From, []byte("before")))
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	step(t, src, tr, spb.Control_SEAL, nil)
	// Field 100 could come from a newer protobuf producer. It has no bearing
	// on ownership and must not reopen a sealed bucket or expose staging.
	route := proto.Clone(tr.From).(*spb.Route)
	route.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	before, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []*spb.Command{
		write(route, []byte("late")),
		{Route: route, Request: &spb.Command_Delete{Delete: &pb.DeleteRequest{Key: keyIn(0)}}},
		{Route: route, Request: &spb.Command_Ack{Ack: &spb.Ack{Region: "b", Bucket: 0, Sequence: 1}}},
	} {
		if _, err := src.ApplyBucket(cmd); !errors.Is(err, switching) || status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("command passed seal: %v", err)
		}
	}
	if _, err := src.ReadBucket(&spb.Query{Route: route, Request: &spb.Query_Get{Get: &pb.GetRequest{Key: keyIn(0)}}}); !errors.Is(err, switching) {
		t.Fatalf("read passed seal: %v", err)
	}
	if _, err := src.GetBorrowed(t.Context(), &pb.GetRequest{Key: keyIn(0)}); !errors.Is(err, switching) {
		t.Fatalf("borrowed read passed seal: %v", err)
	}
	after, err := src.Checkpoint()
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("sealed state changed: %v", err)
	}
	route.Epoch++
	if _, err := src.ApplyBucket(write(route, nil)); !errors.Is(err, stale) {
		t.Fatalf("wrong epoch: %v", err)
	}
	route.GroupId, route.ShardId = tr.To.GroupId, tr.To.ShardId
	if _, err := dst.ApplyBucket(write(route, nil)); !errors.Is(err, switching) {
		t.Fatalf("staging: %v", err)
	}
}

func TestSealAccountsForImportEnvelope(t *testing.T) {
	src, dst, tr := testMachines(t)
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	// All four events have the same encoded overhead. Choose the last payload
	// so the journal fits but its full Raft proposal is one byte too large.
	const payload = 8 << 10
	for range 3 {
		apply(t, src, write(tr.From, make([]byte, payload)))
	}
	sample := &spb.Journal{Changes: src.export.Changes, Sealed: true}
	size := func(j *spb.Journal) int {
		return shardraft.BucketCommandSize(controlCommand(tr, spb.Control_IMPORT, j, 0))
	}
	eventBytes := proto.Size(&spb.Journal{Changes: sample.Changes[:1]})
	lastSize := payload + finalBytes + 1 - size(sample) - eventBytes
	apply(t, src, write(tr.From, make([]byte, lastSize)))
	batch, err := src.tail(tr)
	if err != nil {
		t.Fatal(err)
	}
	if got := size(&spb.Journal{Changes: batch.Journal.Changes, Sealed: true}); got != finalBytes+1 {
		t.Fatalf("unexpected proposal size: %d", got)
	}
	if fitsFinalImport(tr, batch.Journal) {
		t.Fatal("controller would start cutover too soon")
	}
	if _, err := src.control(&spb.Control{Step: spb.Control_SEAL, Transfer: tr}); !errors.Is(err, behind) || src.export.Sealed {
		t.Fatalf("accepted oversized final import: %v", err)
	}
	ack := step(t, dst, tr, spb.Control_IMPORT, batch.Journal)
	if _, err := src.control(&spb.Control{Step: spb.Control_TRIM, Transfer: tr, Position: ack.Position}); err != nil {
		t.Fatal(err)
	}
	// Exercise the exact inclusive limit with a non-zero journal position.
	for range 3 {
		apply(t, src, write(tr.From, make([]byte, payload)))
	}
	sample = &spb.Journal{Changes: src.export.Changes, Position: ack.Position, Sealed: true}
	lastSize = payload + finalBytes - size(sample) - eventBytes
	last := bytes.Repeat([]byte{42}, lastSize)
	apply(t, src, write(tr.From, last))
	final := step(t, src, tr, spb.Control_SEAL, nil).Journal
	if size(final) != finalBytes {
		t.Fatalf("expected exact final limit, got %d", size(final))
	}
	step(t, dst, tr, spb.Control_IMPORT, final)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	if got := dst.slots[0].live.data.Peek(keyIn(0), 0); !bytes.Equal(got.Version.Data, last) {
		t.Fatal("lost write during catch-up")
	}
}

func TestBucketOutboxByteLimit(t *testing.T) {
	src, _, tr := testMachines(t)
	for range 51 {
		apply(t, src, write(tr.From, make([]byte, 10<<10)))
	}
	s := src.slots[0].live.stream
	overhead := pendingSize(s.Pending[0]) - len(s.Pending[0].Data)
	available := DefaultBucketOutboxBytes - proto.Size(s) - overhead
	if _, err := src.ApplyBucket(write(tr.From, make([]byte, available+1))); !errors.Is(err, waitForOutbox) || s.Sequence != 51 {
		t.Fatalf("over limit: sequence=%d err=%v", s.Sequence, err)
	}
	apply(t, src, write(tr.From, make([]byte, available)))
	if proto.Size(s) != DefaultBucketOutboxBytes {
		t.Fatal("expected a full bucket outbox")
	}
	acknowledge(t, src, keyIn(0), 1, s.Sequence)
	if len(s.Pending) != 0 || src.slots[0].live.pendingBytes != 0 {
		t.Fatal("batch ACK did not release all bytes")
	}
}

func TestImportTailRespectsDestinationOutboxBudget(t *testing.T) {
	src, dst, tr := testMachines(t)
	dst.bucketBytes = 128
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	for range 2 {
		apply(t, src, write(tr.From, make([]byte, dst.bucketBytes/2)))
	}
	batch, err := src.tail(tr)
	if err != nil {
		t.Fatal(err)
	}
	_, err = dst.ApplyBucket(controlCommand(tr, spb.Control_IMPORT, batch.Journal, 0))
	dst = roundTrip(t, dst)
	if status.Code(err) != codes.ResourceExhausted || dst.applied != 1 {
		t.Fatalf("expected only the fitting prefix to apply, position=%d: %v", dst.applied, err)
	}
}

func TestExportBudgetPreservesWrites(t *testing.T) {
	src, _, tr := testMachines(t)
	src.target = ""
	step(t, src, tr, spb.Control_BEGIN, nil)
	for i := 1; i <= 60; i++ {
		r := apply(t, src, write(tr.From, bytes.Repeat([]byte{byte(i)}, 10<<10)))
		if r.Put.Rev != uint64(i) {
			t.Fatalf("write %d lost", i)
		}
		if i == 5 {
			if _, err := src.control(&spb.Control{Step: spb.Control_SEAL, Transfer: tr}); !errors.Is(err, behind) {
				t.Fatal("sealed excessive tail")
			}
		}
	}
	if _, err := src.tail(tr); !errors.Is(err, expired) || src.export != nil || src.changeBytes != 0 {
		t.Fatal("oversized export still live")
	}
}

func TestDeletedRevisionSurvivesTransfer(t *testing.T) {
	src, dst, tr := testMachines(t)
	first := apply(t, src, write(tr.From, []byte("data"))).Put.Rev
	apply(t, src, &spb.Command{Route: tr.From, Request: &spb.Command_Delete{Delete: &pb.DeleteRequest{Key: keyIn(0)}}})
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_SEAL, nil).Journal)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	r := write(tr.To, []byte("recreated"))
	r.GetPut().ExpectedRev = proto.Uint64(first)
	if got := apply(t, dst, r).Put.Status; got != pb.PutStatus_PUT_STATUS_CONFLICT {
		t.Fatal("accepted obsolete revision")
	}
	r.GetPut().ExpectedRev = proto.Uint64(0)
	rev := apply(t, dst, r).Put.Rev
	pending := dst.slots[0].live.stream.Pending
	if rev <= first || pending[len(pending)-1].Rev != rev {
		t.Fatal("Store and outbox must use the same fresh revision")
	}
}

func TestStagingCheckpointAfterJournalGrowth(t *testing.T) {
	src, dst, tr := transferPair(t, store.Config{}, 100000)
	// The initial payload alone exceeds the old RPC limit. Leave the WAN
	// suffix outstanding, ACK it and add three more writes during copy.
	// Keep each batch below the default 512 KiB per-bucket outbox budget.
	const batch = 50
	const keys = 2100
	data := make([]byte, 10000)
	for i, n := 0, 0; n < keys; i++ {
		key := strconv.Itoa(i)
		if bucketID(key) != tr.Bucket {
			continue
		}
		n++
		apply(t, src, &spb.Command{Route: tr.From, Request: &spb.Command_Put{Put: &pb.PutRequest{Key: key, Data: data}}})
		if n%batch == 0 && n < keys {
			acknowledge(t, src, key, uint64(n-batch+1), uint64(n))
		}
		if n != keys-3 {
			continue
		}
		var before, frozen runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		first := step(t, src, tr, spb.Control_BEGIN, nil).Journal
		runtime.GC()
		runtime.ReadMemStats(&frozen)
		if first.Pages < 3 || first.Page != 1 {
			t.Fatal("missing page manifest")
		}
		acknowledge(t, src, key, keys-batch+1, uint64(n))
		largest, total := 0, 0
		for num := uint32(1); num <= first.Pages; num++ {
			j := first
			if num != 1 {
				j = readPage(t, src, tr, num)
			}
			total += len(j.Snapshot.Store)
			largest = max(largest, shardraft.BucketCommandSize(controlCommand(tr, spb.Control_IMPORT, j, 0)))
			step(t, dst, tr, spb.Control_IMPORT, j)
			if num == 3 {
				if dst.data.Stats().Keys != 0 || len(dst.staging.stream.Pending) != batch-3 {
					t.Fatal("partial staging visible or missing WAN suffix")
				}
				image := imageBytesOf(t, dst.CaptureImage())
				if err := dst.Restore(image); err != nil {
					t.Fatal(err)
				}
				step(t, dst, tr, spb.Control_IMPORT, j)
			}
		}
		t.Logf("pages=%d arena=%d maxRaftCommand=%d captureHeapDelta=%d", first.Pages, total, largest, int64(frozen.HeapAlloc)-int64(before.HeapAlloc))
		if total <= imageBytes || largest > pageBytes+256 {
			t.Fatal("unexpected transfer size")
		}
	}
	final := step(t, src, tr, spb.Control_SEAL, nil).Journal
	step(t, dst, tr, spb.Control_IMPORT, final)
	dst = roundTrip(t, dst)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	if dst.data.Stats().Keys != keys || !proto.Equal(dst.slots[0].live.stream, src.slots[0].live.stream) {
		t.Fatal("lost keys or outbox after staging restore")
	}
	next := &spb.Transfer{Id: 2, Bucket: tr.Bucket, From: tr.To, To: &spb.Route{GroupId: "a3", ShardId: "3", Epoch: 3}}
	if step(t, dst, next, spb.Control_BEGIN, nil).Journal.Pages < 2 {
		t.Fatal("oversized bucket was not paged on re-export")
	}
}

func readPage(t *testing.T, src *machine, tr *spb.Transfer, num uint32) *spb.Journal {
	t.Helper()
	q := proto.Clone(tr).(*spb.Transfer)
	q.Page = num
	out, err := src.ReadBucket(&spb.Query{Request: &spb.Query_Export{Export: q}})
	if err != nil {
		t.Fatal(err)
	}
	return out.Journal
}

func TestPagedReceipts(t *testing.T) {
	src, dst, tr := testMachines(t)
	src.receiptLimit, dst.receiptLimit = 4<<20, 4<<20
	seed := write(tr.From, []byte("seed"))
	seed.GetPut().IdempotencyKey = new("seed")
	first, err := src.ApplyIdempotent(seed, 0, src.receiptLimit)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5000 {
		conflict := &pb.PutRequest{Key: seed.GetPut().Key, ExpectedRev: new(uint64(0)), IdempotencyKey: new(strconv.Itoa(i))}
		if _, err := src.ApplyIdempotent(conflict, 0, src.receiptLimit); err != nil {
			t.Fatal(err)
		}
	}
	j := step(t, src, tr, spb.Control_BEGIN, nil).Journal
	if j.Pages < 2 {
		t.Fatal("expected multiple receipt pages")
	}
	step(t, dst, tr, spb.Control_IMPORT, j)
	dst = roundTrip(t, dst)
	for num := uint32(2); num <= j.Pages; num++ {
		step(t, dst, tr, spb.Control_IMPORT, readPage(t, src, tr, num))
	}
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_SEAL, nil).Journal)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	seed.Route = tr.To
	replay, err := dst.ApplyIdempotent(seed, 0, dst.receiptLimit)
	if err != nil || !proto.Equal(replay, first) || dst.receiptBytes != src.receiptBytes || len(dst.slots[0].live.receipts) != 5001 {
		t.Fatal("receipt loss", err)
	}
}

func TestRestoredBeginCannotExpandToMultiplePages(t *testing.T) {
	src, _, tr := transferPair(t, store.Config{MaxValueBytes: 200 << 10}, 0)
	// Each pending write also has a copy in the Store. Only the first pair fits.
	value := make([]byte, 160<<10)
	apply(t, src, write(tr.From, value))
	if first := step(t, src, tr, spb.Control_BEGIN, nil).Journal; first.Pages != 1 {
		t.Fatalf("expected a single page, got %d", first.Pages)
	}
	apply(t, src, write(tr.From, value))
	src = roundTrip(t, src)
	if _, err := src.ApplyBucket(controlCommand(tr, spb.Control_BEGIN, nil, 0)); status.Code(err) != codes.Aborted {
		t.Fatalf("changed page count after restore: %v", err)
	}
}

func TestPageFencesAndDiscard(t *testing.T) {
	src, dst, tr := testMachines(t)
	for i, n := 0, 0; n < 130; i++ {
		k := strconv.Itoa(i)
		if bucketID(k) != 0 {
			continue
		}
		if _, err := src.data.Put(k, make([]byte, 10000), nil); err != nil {
			t.Fatal(err)
		}
		n++
	}
	other := keyIn(1)
	if _, err := dst.data.Put(other, []byte("live"), nil); err != nil {
		t.Fatal(err)
	}
	first := step(t, src, tr, spb.Control_BEGIN, nil).Journal
	second := readPage(t, src, tr, 2)
	reject := func(j *spb.Journal) {
		t.Helper()
		if _, err := dst.ApplyBucket(controlCommand(tr, spb.Control_IMPORT, j, 0)); err == nil {
			t.Fatal("unfenced import")
		}
	}
	reject(second)
	step(t, dst, tr, spb.Control_IMPORT, first)
	dst = roundTrip(t, dst)
	// A write to another bucket advances the shared Store sequence without
	// advancing this transfer's journal. A retry must reuse the original view.
	src.slots[1] = slot{epoch: 1, live: src.emptyBucket()}
	put := write(tr.From, []byte("other"))
	put.GetPut().Key = other
	apply(t, src, put)
	retry := step(t, src, tr, spb.Control_BEGIN, nil).Journal
	if !proto.Equal(retry, first) || !proto.Equal(readPage(t, src, tr, 2), second) {
		t.Fatal("repeated BEGIN changed a partially imported snapshot")
	}
	step(t, dst, tr, spb.Control_IMPORT, retry)
	reject(readPage(t, src, tr, 3))
	reject(&spb.Journal{Sealed: true})
	corrupt := proto.Clone(second).(*spb.Journal)
	corrupt.Snapshot.Store = corrupt.Snapshot.Store[:30]
	reject(corrupt)
	if _, err := dst.ApplyBucket(controlCommand(tr, spb.Control_ACTIVATE, nil, 0)); !errors.Is(err, fenced) {
		t.Fatal(err)
	}
	step(t, dst, tr, spb.Control_IMPORT, readPage(t, src, tr, 2))
	src = roundTrip(t, src)
	if _, err := src.ApplyBucket(controlCommand(tr, spb.Control_BEGIN, nil, 0)); status.Code(err) != codes.Aborted {
		t.Fatalf("rebuilt a lost multi-page view: %v", err)
	}
	q := proto.Clone(tr).(*spb.Transfer)
	q.Page = 2
	if _, err := src.tail(q); status.Code(err) != codes.Aborted {
		t.Fatalf("lost view: %v", err)
	}
	step(t, src, tr, spb.Control_RESUME, nil)
	step(t, dst, tr, spb.Control_DISCARD, nil)
	reject(second)
	if dst.staging != nil || dst.data.Stats().Keys != 1 || string(dst.data.Peek(other, 0).Version.Data) != "live" {
		t.Fatal("abort changed live destination")
	}
	tr = proto.Clone(tr).(*spb.Transfer)
	tr.Id++
	first = step(t, src, tr, spb.Control_BEGIN, nil).Journal
	step(t, dst, tr, spb.Control_IMPORT, first)
	for num := uint32(2); num <= first.Pages; num++ {
		step(t, dst, tr, spb.Control_IMPORT, readPage(t, src, tr, num))
	}
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_SEAL, nil).Journal)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	if dst.data.Stats().Keys != 131 || string(dst.data.Peek(other, 0).Version.Data) != "live" {
		t.Fatal("retry lost destination keys")
	}
}

func TestCheckpointCapacityCheckedBeforeBootstrap(t *testing.T) {
	// The first two cases used to allow a permanent replication stall or
	// a delayed secondary to block a transfer. Neither limit is safe even
	// if the initial Store is empty and all events have been acknowledged.
	for _, tc := range []struct {
		name              string
		memory, wire      int64
		replicate, wantOK bool
	}{
		{"two full buckets", 10374374, 18997014, true, false},
		{"undersized destination", 16 << 20, 17 << 20, false, false},
		{"no outgoing queues", 16 << 20, 32 << 20, false, true},
		{"include outgoing queues", 16 << 20, 32 << 20, true, false},
		{"full store and queues", 16 << 20, 96 << 20, true, true},
		{"defaults", 0, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := store.New(store.Config{MaxBytes: tc.memory})
			if err != nil {
				t.Fatal(err)
			}
			info := &spb.Group{GroupId: "a0", Region: "a", MasterRegion: "a", ShardId: "0"}
			if tc.replicate {
				info.TargetRegion = "b"
			}
			n, err := shardraft.NewInstance(shardraft.Config{
				RegionID: "a", GroupID: "a0", PeerID: 1, Peers: []shardraft.Peer{{ID: 1}}, MaxWireBytes: tc.wire,
			}, NewMachine(data, info, 121, nil), shardraft.NewMemoryNetwork())
			if n != nil {
				n.Close()
			}
			if (err == nil) != tc.wantOK {
				t.Fatalf("want valid config = %t, got %v", tc.wantOK, err)
			}
		})
	}
}

func TestFailedRestorePreservesReservedStore(t *testing.T) {
	dst, _ := stagedImport(t, 10, 6000)
	before, err := dst.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	overlap, err := dst.staging.data.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	// A valid Store in isolation, but it contains the staged key.
	bad := append(bytes.Clone(before[:8+binary.BigEndian.Uint64(before)]), overlap...)
	if err := dst.Restore(bad); err == nil {
		t.Fatal("accepted overlapping keys")
	}
	after, err := dst.Checkpoint()
	if err != nil || !bytes.Equal(before, after) || len(dst.data.ImportVictims()) != 1 {
		t.Fatal("failed restore mutated the live Store or dropped the reservation", err)
	}
}

func TestReceiverMovesWithInFlightEvents(t *testing.T) {
	writer, _, master := testMachines(t)
	old, next, tr := testMachines(t)
	old.region, old.group, tr.From.GroupId, old.target = "b", "b1", "b1", ""
	next.region, next.group, tr.To.GroupId, next.target = "b", "b2", "b2", ""
	values := []string{"before", "copying", "after"}
	for _, v := range values {
		apply(t, writer, write(master.From, []byte(v)))
	}
	events := writer.slots[0].live.stream.Pending
	delivery := func(route *spb.Route, from, to int) *spb.Command {
		batch := &spb.EventBatch{Events: events[from:to]}
		return &spb.Command{Route: route, Request: &spb.Command_Replicate{Replicate: batch}}
	}
	if _, err := old.ApplyBucket(delivery(tr.From, 1, 2)); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("accepted stream gap", err)
	}
	apply(t, old, delivery(tr.From, 0, 1))
	step(t, next, tr, spb.Control_IMPORT, step(t, old, tr, spb.Control_BEGIN, nil).Journal)
	apply(t, old, delivery(tr.From, 0, 2)) // lost first ACK, one new event during copy
	seal := step(t, old, tr, spb.Control_SEAL, nil)
	if _, err := old.ApplyBucket(delivery(tr.From, 2, 3)); !errors.Is(err, switching) {
		t.Fatalf("delivery past seal: %v", err)
	}
	step(t, next, tr, spb.Control_IMPORT, seal.Journal)
	next = roundTrip(t, next)
	step(t, next, tr, spb.Control_ACTIVATE, nil)
	step(t, old, tr, spb.Control_CLEANUP, nil)
	apply(t, next, delivery(tr.To, 0, 2)) // duplicate across the move
	apply(t, next, delivery(tr.To, 0, 3)) // duplicate prefix plus new suffix
	b := next.slots[0].live
	if b.stream.Sequence != 3 || len(b.stream.Pending) != 0 {
		t.Fatal("receiver did not preserve the stream cursor")
	}
	for i, value := range values {
		if got := b.data.Peek(keyIn(0), uint64(i+1)); string(got.Version.Data) != value {
			t.Fatalf("receiver lost version %d: %v", i+1, got)
		}
	}
}

// A write to another bucket can evict an exported key from the shared LRU.
// The deletion must reach both the temporary copy and the remote outbox.
func TestEvictionInAnotherBucketDuringCopy(t *testing.T) {
	src, dst, tr := transferPair(t, store.Config{MaxVersions: 1, MaxBytes: 256, MaxValueBytes: 128}, 0)
	src.slots[90] = slot{live: src.emptyBucket(), epoch: 1}
	apply(t, src, write(tr.From, make([]byte, 100)))
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	other := write(tr.From, make([]byte, 100))
	other.GetPut().Key = keyIn(90)
	apply(t, src, other)
	sealed := step(t, src, tr, spb.Control_SEAL, nil)
	step(t, dst, tr, spb.Control_IMPORT, sealed.Journal)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	step(t, src, tr, spb.Control_CLEANUP, nil)
	events := dst.slots[0].live.stream.Pending
	if len(events) != 2 || !events[1].Delete || events[1].Key != keyIn(0) || dst.data.Stats().Keys != 0 || src.data.Peek(other.GetPut().Key, 0).Status != store.GetHit {
		t.Fatalf("eviction or unrelated key lost: %v", events)
	}
}

func TestImportReservesEvictionUntilActivation(t *testing.T) {
	src, dst, tr := transferPair(t, store.Config{MaxVersions: 1, MaxBytes: 256, MaxValueBytes: 128}, 2)
	dst.slots[90] = slot{live: dst.emptyBucket(), epoch: 1}
	key := keyIn(90)
	putEvent(t, dst, key, make([]byte, 100))
	apply(t, src, write(tr.From, make([]byte, 100)))
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	sealed := step(t, src, tr, spb.Control_SEAL, nil).Journal
	// One resident event, one imported event and one eviction cannot fit.
	if _, err := dst.ApplyBucket(controlCommand(tr, spb.Control_IMPORT, sealed, 0)); !errors.Is(err, waitForOutbox) || dst.ready {
		t.Fatalf("import without outbox capacity: %v", err)
	}
	acknowledge(t, dst, key, 1, 1)
	step(t, dst, tr, spb.Control_IMPORT, sealed)
	dst = roundTrip(t, dst)
	if dst.data.Peek(key, 0).Status != store.GetHit || dst.pendingCount.Load() != 0 {
		t.Fatal("reservation evicted live data before commit")
	}
	aborted := roundTrip(t, dst)
	step(t, aborted, tr, spb.Control_DISCARD, nil)
	if aborted.data.Peek(key, 0).Status != store.GetHit || len(aborted.data.ImportVictims()) != 0 || aborted.pendingCount.Load() != 0 {
		t.Fatal("discard lost a live key or left a reservation")
	}
	for range 2 {
		step(t, dst, tr, spb.Control_ACTIVATE, nil)
	}
	events := dst.slots[90].live.stream.Pending
	if dst.data.Peek(key, 0).Status != store.GetMiss || dst.data.Peek(keyIn(0), 0).Status != store.GetHit ||
		dst.pendingCount.Load() != 2 || len(events) != 1 || !events[0].Delete || events[0].Key != key || events[0].Sequence != 2 {
		t.Fatalf("incorrect activation or eviction: %v", events)
	}
}

// A sealed but uncommitted import. The outboxes are empty and installing
// the incoming 8 KiB bucket would evict the resident key in bucket 90.
func stagedImport(t *testing.T, limit int, versions ...int) (*machine, *spb.Transfer) {
	t.Helper()
	src, dst, tr := transferPair(t, store.Config{MaxBytes: 12 << 10}, limit)
	seed := func(m *machine, id uint32, sizes ...int) {
		t.Helper()
		m.slots[id] = slot{live: m.emptyBucket(), epoch: 1}
		key := keyIn(id)
		for i, size := range sizes {
			putEvent(t, m, key, make([]byte, size))
			acknowledge(t, m, key, uint64(i+1), uint64(i+1))
		}
	}
	seed(src, 0, 8000)
	seed(dst, 90, versions...)
	seed(dst, 91)
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_SEAL, nil).Journal)
	return dst, tr
}

func TestPutDuringStagedImport(t *testing.T) {
	dst, tr := stagedImport(t, 2, 6000)
	resident, other := keyIn(90), keyIn(91)
	// Both live keys fit. Charging the staging copy here would permanently
	// evict the resident key even if CP subsequently aborts this transfer.
	r, err := dst.Put(t.Context(), &pb.PutRequest{Key: other, Data: make([]byte, 1000)})
	if err != nil || r.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(r, err)
	}
	if dst.pendingCount.Load() != 1 || dst.data.Peek(resident, 0).Status != store.GetHit {
		t.Fatal("Put evicted a live key for an uncommitted import")
	}
	aborted := roundTrip(t, dst)
	step(t, aborted, tr, spb.Control_DISCARD, nil)
	if aborted.data.Peek(resident, 0).Status != store.GetHit || aborted.data.Peek(other, 0).Status != store.GetHit ||
		len(aborted.slots[90].live.stream.Pending) != 0 || aborted.pendingCount.Load() != 1 {
		t.Fatal("aborted import changed live data or published an eviction")
	}
	// One slot remains for the eviction. A further write must not steal it.
	_, err = dst.Put(t.Context(), &pb.PutRequest{Key: other, Data: []byte("again")})
	if !errors.Is(err, waitForOutbox) || dst.data.Peek(other, 0).LatestRev != r.Rev {
		t.Fatalf("outbox reservation was not preserved: %v", err)
	}
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	if dst.pendingCount.Load() != 2 || dst.data.Peek(resident, 0).Status != store.GetMiss ||
		dst.data.Peek(other, 0).Status != store.GetHit || dst.data.Peek(keyIn(0), 0).Status != store.GetHit {
		t.Fatal("activation did not honor the projected LRU")
	}
}

func TestDeleteDuringStagedImport(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sizes    []int
		rev      uint64
		wantKeys int
	}{
		{"entire victim", []int{6000}, 0, 1},
		{"last version", []int{6000}, 1, 2},
		{"remaining version fits", []int{3000, 3000}, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst, tr := stagedImport(t, 1, tc.sizes...)
			r, err := dst.Delete(t.Context(), &pb.DeleteRequest{Key: keyIn(90), Rev: tc.rev})
			if err != nil || r.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
				t.Fatal(r, err)
			}
			step(t, dst, tr, spb.Control_ACTIVATE, nil)
			events := dst.slots[90].live.stream.Pending
			if dst.data.Stats().Keys != tc.wantKeys || dst.pendingCount.Load() != 1 ||
				len(events) != 1 || !events[0].Delete || events[0].Rev != tc.rev {
				t.Fatalf("duplicate or incorrect deletion: %v", events)
			}
		})
	}
	t.Run("remaining version still needs eviction", func(t *testing.T) {
		dst, tr := stagedImport(t, 1, 1000, 5000)
		_, err := dst.Delete(t.Context(), &pb.DeleteRequest{Key: keyIn(90), Rev: 1})
		got := dst.data.Peek(keyIn(90), 1)
		if status.Code(err) != codes.ResourceExhausted || got.Status != store.GetHit || got.LatestRev != 2 || dst.pendingCount.Load() != 0 {
			t.Fatalf("failed admission changed state: %v", err)
		}
		step(t, dst, tr, spb.Control_ACTIVATE, nil)
	})
}
