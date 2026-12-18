package sharding

import (
	"bytes"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func testStore() *store.Store {
	data, err := store.New(store.Config{})
	if err != nil {
		panic(err)
	}
	return data
}

func testMachines() (*machine, *machine, *spb.Transfer) {
	src := &machine{data: testStore(), group: "a1", shard: "1", region: "a", master: "a", regions: []string{"a", "b", "c"}}
	dst := &machine{data: testStore(), group: "a2", shard: "2", region: "a", master: "a", regions: src.regions}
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
	return apply(t, m, &spb.Command{Request: &spb.Command_Control{Control: &spb.Control{Step: phase, Transfer: tr, Journal: j}}})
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
	n := &machine{
		data: data, group: m.group, shard: m.shard, region: m.region, master: m.master,
		regions: m.regions, sourceGroupID: m.sourceGroupID, limit: m.limit,
	}
	if m.pendingCount != nil {
		n.pendingCount = new(atomic.Int64)
	}
	if err = n.Restore(p); err != nil {
		t.Fatal(err)
	}
	// Byte counters are local and must agree with the restored protobuf state.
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
	register := func(id uint64, limits store.Config, outbox int) error {
		t.Helper()
		data, err := store.New(limits)
		if err != nil {
			t.Fatal(err)
		}
		n, err := shardraft.NewInstance(shardraft.Config{
			RegionID: "a", GroupID: identity.GroupId, PeerID: id, Peers: []shardraft.Peer{{ID: 1}, {ID: 2}},
		}, NewMachine(data, identity, outbox, nil), network)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { n.Close() })
		return network.Register(n)
	}
	if err := register(1, store.Config{}, 2); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		config store.Config
		limit  int
	}{
		{store.Config{}, 1},
		{store.Config{MaxVersions: 1}, 2},
		{store.Config{MaxBytes: 12 << 10}, 2},
		{store.Config{MaxValueBytes: 1024}, 2},
	} {
		if err := register(2, tc.config, tc.limit); err == nil {
			t.Fatalf("registered incompatible voter: %+v", tc)
		}
	}
	if err := register(2, store.Config{MaxVersions: store.DefaultMaxVersions}, 2); err != nil {
		t.Fatalf("equivalent configuration: %v", err)
	}
}

func TestCheckpointPreservesReplicationSource(t *testing.T) {
	replica := func(source string) *machine {
		return NewMachine(testStore(), &spb.Group{
			GroupId: "b0", ShardId: "0", Region: "b", MasterRegion: "a", SourceGroupId: source,
		}, 2, nil)
	}
	current := replica("a0")
	data, err := current.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	restored := replica("a0")
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	if restored.RaftConfig() != current.RaftConfig() {
		t.Fatal("restore changed the replication source")
	}
	stale := replica("previous-a0")
	if err := stale.Restore(data); err == nil {
		t.Fatal("restored a checkpoint from a different replication source")
	}
}

func TestRestoreRejectsDifferentOutboxLimit(t *testing.T) {
	src, _, _ := testMachines()
	src.limit = 2
	data, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	other, _, _ := testMachines()
	other.limit = 1
	apply(t, other, write(other.local(keyIn(0)), []byte("live")))
	if err := other.Restore(data); err == nil || other.data.Peek(keyIn(0), 0).Status != store.GetHit {
		t.Fatalf("restore with incompatible limit changed live state or succeeded: %v", err)
	}
}

func TestExportCheckpointKeepsOnlyJournal(t *testing.T) {
	src, dst, tr := testMachines()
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
		if got := next.data.Versions(keyIn(0)); len(got) != 2 || string(got[1].Data) != "second" ||
			len(next.slots[0].live.stream.Pending) != 2 || next.slots[0].live.stream.Acknowledged["b"] != 1 {
			t.Fatal("lost or duplicated an event after BEGIN retry")
		}
	}
}

func TestTransferCheckpointAndOutbox(t *testing.T) {
	src, dst, tr := testMachines()
	key := keyIn(0)
	first := apply(t, src, write(tr.From, []byte("one"))).Put.Rev
	snap := step(t, src, tr, spb.Control_BEGIN, nil).Journal
	second := apply(t, src, write(tr.From, []byte("two"))).Put.Rev
	ack := func(region string) *spb.Command {
		return &spb.Command{Route: tr.From, Request: &spb.Command_Ack{Ack: &spb.Ack{Region: region, Bucket: 0, Sequence: 1}}}
	}
	apply(t, src, ack("b"))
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
	if _, err := src.ApplyBucket(ack("c")); !errors.Is(err, switching) {
		t.Fatal("ack slipped past seal")
	}
	step(t, dst, tr, spb.Control_IMPORT, final)
	dst = roundTrip(t, dst)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	step(t, src, tr, spb.Control_CLEANUP, nil)
	if src.slots[0].live != nil || src.export != nil || dst.staging != nil {
		t.Fatal("transfer retained old state")
	}
	if _, err := src.control(&spb.Control{Transfer: tr, Step: spb.Control_RESUME}); !errors.Is(err, fenced) {
		t.Fatal("late resume succeeded")
	}
	stream := dst.slots[0].live.stream
	if stream.Sequence != 3 || len(stream.Pending) != 3 || stream.Acknowledged["b"] != 1 ||
		string(stream.Pending[0].Data) != "one" || stream.Pending[1].Rev != second || !stream.Pending[2].Delete {
		t.Fatalf("outbox: %v", stream)
	}
	replica := &machine{data: testStore(), group: "c1", shard: "1", region: "c", master: "a", regions: src.regions}
	replica.slots[0] = slot{epoch: 1, live: replica.emptyBucket()}
	deliver := func(e *spb.Event) error {
		batch := &spb.EventBatch{Events: []*spb.Event{e}}
		_, err := replica.ApplyBucket(&spb.Command{Route: &spb.Route{GroupId: "c1", ShardId: "1", Epoch: 1}, Request: &spb.Command_Replicate{Replicate: batch}})
		return err
	}
	if deliver(stream.Pending[1]) == nil {
		t.Fatal("accepted stream gap")
	}
	for _, e := range stream.Pending {
		for range 2 { // lost ACK
			if err := deliver(e); err != nil {
				t.Fatal(err)
			}
		}
	}
	received := roundTrip(t, replica).slots[0].live
	if received.stream.Sequence != 3 || received.data.Peek(key, 0).Version.Rev != second || len(received.data.Versions(key)) != 1 {
		t.Fatal("replica diverged")
	}
	late := ack("c")
	late.Route = tr.To
	apply(t, dst, late)
	if len(stream.Pending) != 2 || stream.Pending[0].Sequence != 2 || dst.slots[0].live.pendingBytes != pendingSize(stream.Pending...) {
		t.Fatal("failed to trim acknowledged prefix")
	}
}

func TestAbortFencesDelayedProposals(t *testing.T) {
	src, dst, tr := testMachines()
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
	src, dst, tr := testMachines()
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
	src, dst, tr := testMachines()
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

func TestOutboxReservesRoomForDelayedAcks(t *testing.T) {
	src, _, tr := testMachines()
	for range 51 {
		apply(t, src, write(tr.From, make([]byte, 10<<10)))
	}
	b := src.slots[0].live
	s := b.stream
	// Each region's cursor needs seven bytes. Ten bytes would fit one
	// cursor, but admission must reserve space for both.
	eventOverhead := proto.Size(&spb.Stream{Pending: s.Pending[:1]}) - len(s.Pending[0].Data)
	available := outboxBytes - proto.Size(s) - eventOverhead
	for _, spare := range []int{5, 10, 13} {
		_, err := src.ApplyBucket(write(tr.From, make([]byte, available-spare)))
		if status.Code(err) != codes.ResourceExhausted || b.data.Revision() != 51 || s.Sequence != 51 || len(s.Pending) != 51 {
			t.Fatalf("write with %d bytes for ACKs: sequence=%d err=%v", spare, s.Sequence, err)
		}
	}
	apply(t, src, write(tr.From, make([]byte, available-14)))
	for seq := uint64(1); seq <= s.Sequence; seq++ {
		apply(t, src, &spb.Command{Route: tr.From, Request: &spb.Command_Ack{Ack: &spb.Ack{Region: "b", Sequence: seq}}})
		if proto.Size(s) > outboxBytes || len(s.Pending) != 52 {
			t.Fatalf("outbox after ACK %d: size=%d pending=%d", seq, proto.Size(s), len(s.Pending))
		}
	}
}

func TestExportBudgetPreservesWrites(t *testing.T) {
	src, _, tr := testMachines()
	src.regions = []string{"a"}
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
	src, dst, tr := testMachines()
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
	if got := apply(t, dst, r).Put.Rev; got <= first {
		t.Fatal("reused deleted revision")
	}
}

func TestStagingCheckpointAfterJournalGrowth(t *testing.T) {
	src, dst, tr := testMachines()
	src.regions, dst.regions = []string{"a"}, []string{"a"}
	// Fill the bucket with ordinary 10 KiB values. Its base64-encoded Store
	// fits in the initial RPC, but the last two writes push it over the limit.
	data := make([]byte, store.DefaultMaxValueBytes)
	for i, n := 0, 0; n < 1148; i++ {
		key := strconv.Itoa(i)
		if bucketID(key) != tr.Bucket {
			continue
		}
		cmd := &spb.Command{Route: tr.From, Request: &spb.Command_Put{Put: &pb.PutRequest{Key: key, Data: data}}}
		apply(t, src, cmd)
		n++
		if n == 1146 {
			snapshot := step(t, src, tr, spb.Control_BEGIN, nil).Journal
			step(t, dst, tr, spb.Control_IMPORT, snapshot)
		}
	}
	final := step(t, src, tr, spb.Control_SEAL, nil).Journal
	step(t, dst, tr, spb.Control_IMPORT, final)
	img, err := dst.staging.image()
	if err != nil || proto.Size(img) <= imageBytes {
		t.Fatalf("expected staging above initial RPC limit: %d bytes, %v", proto.Size(img), err)
	}
	dst = roundTrip(t, dst)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	if dst.data.Stats().Keys != 1148 {
		t.Fatal("lost keys after restoring staging")
	}
}

func TestReceiverMovesWithInFlightEvents(t *testing.T) {
	writer, _, master := testMachines()
	old, next, tr := testMachines()
	old.region, old.group, tr.From.GroupId = "b", "b1", "b1"
	next.region, next.group, tr.To.GroupId = "b", "b2", "b2"
	for _, v := range []string{"before", "copying", "after"} {
		apply(t, writer, write(master.From, []byte(v)))
	}
	events := writer.slots[0].live.stream.Pending
	delivery := func(route *spb.Route, from, to int) *spb.Command {
		batch := &spb.EventBatch{Events: events[from:to]}
		return &spb.Command{Route: route, Request: &spb.Command_Replicate{Replicate: batch}}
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
	if b.stream.Sequence != 3 || len(b.stream.Pending) != 0 || len(b.data.Versions(keyIn(0))) != 3 ||
		string(b.data.Peek(keyIn(0), 0).Version.Data) != "after" {
		t.Fatal("receiver did not preserve the stream cursor and versions")
	}
}

// A write to another bucket can evict an exported key from the shared LRU.
// The deletion must reach both the temporary copy and the remote outbox.
func TestEvictionInAnotherBucketDuringCopy(t *testing.T) {
	src, dst, tr := testMachines()
	data, err := store.New(store.Config{MaxVersions: 1, MaxBytes: 256, MaxValueBytes: 128})
	if err != nil {
		t.Fatal(err)
	}
	src.data = data
	dst.data, _ = store.New(data.Config())
	for _, id := range []uint32{0, 90} {
		src.slots[id] = slot{live: src.emptyBucket(), epoch: 1}
	}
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
	src, dst, tr := testMachines()
	cfg := store.Config{MaxVersions: 1, MaxBytes: 256, MaxValueBytes: 128}
	for _, m := range []*machine{src, dst} {
		var err error
		m.data, err = store.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	src.slots[0] = slot{live: src.emptyBucket(), epoch: 1}
	dst.slots[90] = slot{live: dst.emptyBucket(), epoch: 1}
	dst.limit, dst.pendingCount = 2, new(atomic.Int64)
	key := keyIn(90)
	resident := write(dst.local(key), make([]byte, 100))
	resident.GetPut().Key = key
	apply(t, dst, resident)
	apply(t, src, write(tr.From, make([]byte, 100)))
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	sealed := step(t, src, tr, spb.Control_SEAL, nil).Journal
	// One resident event, one imported event and one eviction cannot fit.
	if _, err := dst.ApplyBucket(controlCommand(tr, spb.Control_IMPORT, sealed, 0)); !errors.Is(err, waitForOutbox) || dst.ready {
		t.Fatalf("import without outbox capacity: %v", err)
	}
	for _, region := range []string{"b", "c"} {
		apply(t, dst, &spb.Command{Route: dst.local(key), Request: &spb.Command_Ack{Ack: &spb.Ack{Region: region, Bucket: 90, Sequence: 1}}})
	}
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
	src, dst, tr := testMachines()
	for _, m := range []*machine{src, dst} {
		data, err := store.New(store.Config{MaxBytes: 12 << 10})
		if err != nil {
			t.Fatal(err)
		}
		m.data, m.regions, m.limit, m.pendingCount = data, []string{"a", "b"}, limit, new(atomic.Int64)
	}
	seed := func(m *machine, id uint32, sizes ...int) {
		t.Helper()
		m.slots[id] = slot{live: m.emptyBucket(), epoch: 1}
		key := keyIn(id)
		for i, size := range sizes {
			r, err := m.Put(t.Context(), &pb.PutRequest{Key: key, Data: make([]byte, size)})
			if err != nil || r.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
				t.Fatal(r, err)
			}
			ack := &spb.Ack{Region: "b", Bucket: id, Sequence: uint64(i + 1)}
			apply(t, m, &spb.Command{Route: m.local(key), Request: &spb.Command_Ack{Ack: ack}})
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
		{"last version", []int{6000}, 1, 1},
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
		if status.Code(err) != codes.ResourceExhausted || len(dst.data.Versions(keyIn(90))) != 2 || dst.pendingCount.Load() != 0 {
			t.Fatalf("failed admission changed state: %v", err)
		}
		step(t, dst, tr, spb.Control_ACTIVATE, nil)
	})
}
