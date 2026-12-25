package sharding

import (
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	rpb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func streamPair(t *testing.T, cfg store.Config, limit int) (*machine, *machine) {
	t.Helper()
	newGroup := func(region, target, source string) *machine {
		data, err := store.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return NewMachine(data, &spb.Group{
			GroupId: region + "0", ShardId: "0", Region: region, MasterRegion: "a",
			TargetRegion: target, SourceGroupId: source,
		}, limit, nil)
	}
	return newGroup("a", "b", ""), newGroup("b", "", "a0")
}

func putEvent(t *testing.T, src *machine, key string, data []byte) uint64 {
	t.Helper()
	r, err := src.Put(t.Context(), &pb.PutRequest{Key: key, Data: data})
	if err != nil || r.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		t.Fatal(r, err)
	}
	return r.Rev
}

func acknowledge(t *testing.T, src *machine, key string, first, last uint64) {
	t.Helper()
	ack := &spb.Ack{Bucket: bucketID(key), Region: "b", FirstSequence: first, Sequence: last}
	apply(t, src, &spb.Command{Route: src.local(key), Request: &spb.Command_Ack{Ack: ack}})
}

func TestOutboxCapacityAndOnlySuccessfulChanges(t *testing.T) {
	src, _ := streamPair(t, store.Config{MaxBytes: 500, MaxValueBytes: 256, MaxVersions: 1}, 3)
	ctx := t.Context()
	resp, err := src.Put(ctx, &pb.PutRequest{Key: "a", ExpectedRev: proto.Uint64(99)})
	if err != nil || resp.GetStatus() != pb.PutStatus_PUT_STATUS_CONFLICT {
		t.Fatal(resp, err)
	}
	if _, err := src.Delete(ctx, &pb.DeleteRequest{Key: "a"}); err != nil || src.pendingCount.Load() != 0 {
		t.Fatal("no-op changed outbox", err)
	}
	for _, k := range []string{"a", "b", "c"} {
		putEvent(t, src, k, make([]byte, 10))
	}
	if _, err := src.Delete(ctx, &pb.DeleteRequest{Key: "a"}); status.Code(err) != codes.ResourceExhausted {
		t.Fatal("delete with full outbox", err)
	}
	acknowledge(t, src, "a", 1, 1)
	acknowledge(t, src, "b", 1, 1)

	// A Put that evicts two keys needs three free slots, including the Put itself.
	before, err := src.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	d := make([]byte, 200)
	if _, err := src.Put(ctx, &pb.PutRequest{Key: "d", Data: d}); status.Code(err) != codes.ResourceExhausted {
		t.Fatal("partial admission of evictions", err)
	}
	after, err := src.Checkpoint()
	if err != nil || !bytes.Equal(before, after) || src.pendingCount.Load() != 1 {
		t.Fatal("failed admission changed state", err)
	}
	acknowledge(t, src, "c", 1, 1)
	if rev := putEvent(t, src, "d", d); rev != 4 {
		t.Fatalf("revision %d after retry", rev)
	}
	src = roundTrip(t, src)
	if src.pendingCount.Load() != 3 || src.data.Stats().Keys != 2 {
		t.Fatal("expected one Put and two evictions")
	}
	for _, k := range []string{"a", "b", "d"} {
		events := src.slots[bucketID(k)].live.stream.Pending
		if len(events) != 1 || events[0].Key != k || events[0].Delete != (k != "d") {
			t.Fatalf("events for %q: %v", k, events)
		}
	}
}

func TestExpireSkipsFullBucketAndRetriesAfterAck(t *testing.T) {
	src, _ := streamPair(t, store.Config{}, 2)
	// Either the Put or its Delete fits this stream, but not both.
	blocked := strings.Repeat("x", DefaultBucketOutboxBytes/2)
	other := keyIn((bucketID(blocked) + 1) % count)
	for _, key := range []string{blocked, other} {
		res, err := src.PutWithExpiration(&rpb.PutWithExpirationRequest{
			Request: &pb.PutRequest{Key: key}, ExpiresAtUnixMs: 100,
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatal(res, err)
		}
	}
	acknowledge(t, src, other, 1, 1)
	req := &rpb.ExpireRequest{CutoffUnixMs: 100, Limit: 1}
	expire := func(want string) {
		t.Helper()
		out, err := src.Expire(req)
		if err != nil || len(out.GetExpiredKeys()) != 1 || out.ExpiredKeys[0] != want {
			t.Fatalf("expected one expiration in bucket %d, got %d: %v", bucketID(want), len(out.GetExpiredKeys()), err)
		}
		events := src.slots[bucketID(want)].live.stream.Pending
		if len(events) != 1 || !events[0].Delete || events[0].Sequence != 2 || src.data.Peek(want, 0).Status != store.GetMiss {
			t.Fatal("expiration and replicated deletion disagree")
		}
	}
	expire(other)
	if src.data.Peek(blocked, 0).Status != store.GetHit || src.pendingCount.Load() != 2 {
		t.Fatal("blocked key was deleted without space for its event")
	}
	acknowledge(t, src, blocked, 1, 1)
	expire(blocked)
}

func TestReplicatedKeyMustRemainDeletable(t *testing.T) {
	src, _ := streamPair(t, store.Config{MaxBytes: DefaultBucketOutboxBytes + 128}, 0)
	// This Put fits with sequence 1, but a later Delete would not.
	key := strings.Repeat("x", DefaultBucketOutboxBytes-24)
	first := &spb.Event{Key: key, StreamId: src.streamID(bucketID(key)), Rev: 1, Retained: 1, Sequence: 1}
	if proto.Size(&spb.Stream{Sequence: 1, Pending: []*spb.Event{first}}) > DefaultBucketOutboxBytes {
		t.Fatal("test needs a Put that fits the empty outbox")
	}
	if _, err := src.Put(t.Context(), &pb.PutRequest{Key: key}); status.Code(err) != codes.ResourceExhausted ||
		src.data.Stats().Keys != 0 || src.pendingCount.Load() != 0 {
		t.Fatal("accepted a key that could become impossible to delete", err)
	}

	key = key[:DefaultBucketOutboxBytes-48]
	rev := putEvent(t, src, key, nil)
	acknowledge(t, src, key, 1, 1)
	for _, seq := range []uint64{127, 16383, math.MaxUint64 - 1} {
		m := roundTrip(t, src)
		stream := m.slots[bucketID(key)].live.stream
		stream.Sequence = seq // all intervening events have been acknowledged
		if seq == math.MaxUint64-1 {
			putEvent(t, m, keyIn((bucketID(key)+1)%count), make([]byte, 1024)) // LRU
		} else if _, err := m.Delete(t.Context(), &pb.DeleteRequest{Key: key, Rev: rev}); err != nil {
			t.Fatal(err)
		}
		if len(stream.Pending) != 1 || !stream.Pending[0].Delete || stream.Sequence != seq+1 || proto.Size(stream) > DefaultBucketOutboxBytes {
			t.Fatalf("missing or oversized deletion after sequence %d", seq)
		}
	}
}

func TestStreamCheckpointFreezesPendingEvents(t *testing.T) {
	src, _ := streamPair(t, store.Config{}, 10)
	putEvent(t, src, "k", []byte("one"))
	putEvent(t, src, "k", []byte("two"))
	b := src.slots[bucketID("k")].live
	if err := src.ack(b, &spb.Ack{Region: "b", Sequence: 2}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("ACK skipped a sequence", err)
	}
	acknowledge(t, src, "k", 1, 1)
	encode := src.CaptureCheckpoint()
	acknowledge(t, src, "k", 2, 2)
	if _, err := src.Delete(t.Context(), &pb.DeleteRequest{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := encode(t.Context(), &buf); err != nil {
		t.Fatal(err)
	}
	if err := src.Restore(buf.Bytes()[:buf.Len()-1]); err == nil || src.data.Stats().Keys != 0 ||
		src.slots[bucketID("k")].live.stream.Sequence != 3 || src.pendingCount.Load() != 1 {
		t.Fatal("corrupt checkpoint changed state", err)
	}
	if err := src.Restore(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	b = src.slots[bucketID("k")].live
	events := b.stream.Pending
	if src.pendingCount.Load() != 1 || len(events) != 1 || events[0].Sequence != 2 ||
		string(events[0].Data) != "two" || src.data.Peek("k", 0).LatestRev != 2 {
		t.Fatal("store and outbox did not restore to the same point")
	}
	acknowledge(t, src, "k", 2, 2)
	acknowledge(t, src, "k", 2, 2)
	if b.pendingBytes != 0 || src.pendingCount.Load() != 0 {
		t.Fatal("duplicate ACK changed capacity")
	}
	b.stream.Sequence = math.MaxUint64
	if _, err := src.Put(t.Context(), &pb.PutRequest{Key: "k"}); status.Code(err) != codes.ResourceExhausted || src.data.Peek("k", 0).LatestRev != 2 {
		t.Fatal("stream sequence overflow changed state", err)
	}
}

func TestDelayedEvictionCannotEraseRecreatedKey(t *testing.T) {
	src, dst := streamPair(t, store.Config{MaxBytes: 176, MaxValueBytes: 16}, 10)
	k := keyIn(0)
	read := func() *spb.Command {
		t.Helper()
		r, err := src.pending(&spb.Pending{Region: "b"})
		if err != nil || r.Pending == nil {
			t.Fatal("missing event batch", err)
		}
		return &spb.Command{Route: dst.local(k), Request: &spb.Command_Replicate{Replicate: r.Pending}}
	}
	putEvent(t, src, k, []byte("old"))
	apply(t, dst, read())
	acknowledge(t, src, k, 1, 1)
	putEvent(t, src, keyIn(1), []byte("other"))
	delayed := read()
	if events := delayed.GetReplicate().Events; len(events) != 1 || !events[0].Delete || events[0].Key != k {
		t.Fatal("expected an eviction", events)
	}
	putEvent(t, src, k, []byte("new"))
	apply(t, dst, read())
	dst = roundTrip(t, dst)
	apply(t, dst, delayed)
	if got := dst.data.Peek(k, 0); got.LatestRev != 3 || string(got.Version.Data) != "new" || dst.pendingCount.Load() != 0 {
		t.Fatal("late eviction changed recreated key", got)
	}
}

func TestReplicationDropsEvictedVersions(t *testing.T) {
	for _, tc := range []struct {
		cfg  store.Config
		kept int
	}{
		{store.Config{MaxVersions: 2}, 2},
		{store.Config{MaxBytes: 208, MaxValueBytes: 64}, 1},
	} {
		src, dst := streamPair(t, tc.cfg, 10)
		for i := range 3 {
			putEvent(t, src, "k", bytes.Repeat([]byte{byte(i)}, 32))
		}
		r, err := src.pending(&spb.Pending{Region: "b"})
		if err != nil {
			t.Fatal(err)
		}
		apply(t, dst, &spb.Command{Route: dst.local("k"), Request: &spb.Command_Replicate{Replicate: r.Pending}})
		for rev := uint64(1); rev <= 3; rev++ {
			got := dst.data.Peek("k", rev)
			if (got.Status == store.GetHit) != (int(rev) > 3-tc.kept) || !reflect.DeepEqual(got, src.data.Peek("k", rev)) {
				t.Fatalf("unexpected replica version %d: %v", rev, got)
			}
		}
	}
}

func TestPendingBatchFreesSpaceAcrossKeys(t *testing.T) {
	// With space for two keys, the final Put in bucket 2 takes the space
	// needed by the first pending Put in bucket 0. Its eviction is behind it.
	src, dst := streamPair(t, store.Config{MaxBytes: 20000}, 0)
	add := func(key string) { putEvent(t, src, key, make([]byte, 9000)) }
	q := &spb.Pending{Region: "b"}
	deliver := func(wantID uint32, size int) {
		t.Helper()
		p, err := src.pending(q)
		if err != nil || len(p.Pending.GetEvents()) != size {
			t.Fatalf("want %d events, got %d: %v", size, len(p.GetPending().GetEvents()), err)
		}
		events := p.Pending.Events
		first, last := events[0], events[len(events)-1]
		if id := bucketID(first.Key); id != wantID {
			t.Fatalf("unexpected bucket %d, want %d", id, wantID)
		}
		apply(t, dst, &spb.Command{Route: dst.local(first.Key), Request: &spb.Command_Replicate{Replicate: p.Pending}})
		acknowledge(t, src, first.Key, first.Sequence, last.Sequence)
		q.StartBucket = (wantID + 1) % count
	}
	add("1329")
	deliver(1, 1)
	add("1187")
	deliver(0, 1)
	add("1204")
	add("1450")
	deliver(1, 1)
	deliver(2, 1)
	deliver(0, 2)
	if p, err := src.pending(q); err != nil || p.Pending != nil {
		t.Fatal("outbox not drained", err)
	}
	if dst.data.Stats().Keys != 2 || dst.data.Peek("1204", 0).LatestRev != 3 || dst.data.Peek("1450", 0).LatestRev != 4 {
		t.Fatal("replica diverged")
	}
}

func TestPendingExcludesBusyBucketsWithoutDiscardingEvents(t *testing.T) {
	src, _ := streamPair(t, store.Config{}, 4)
	a, b := keyIn(0), keyIn(1)
	putEvent(t, src, a, nil)
	putEvent(t, src, a, nil)
	putEvent(t, src, b, nil)
	q := &spb.Pending{Region: "b", Excluded: []byte{1}}
	read := func() []*spb.Event {
		t.Helper()
		got, err := src.ReadBucket(&spb.Query{Request: &spb.Query_Pending{Pending: q}})
		if err != nil {
			t.Fatal(err)
		}
		return got.GetPending().GetEvents()
	}
	if events := read(); len(events) != 1 || events[0].Key != b {
		t.Fatal("did not advance past busy bucket", events)
	}
	acknowledge(t, src, b, 1, 1)
	if events := read(); len(events) != 0 {
		t.Fatal("busy bucket was returned on wrap-around", events)
	}
	q.Excluded = nil
	if events := read(); len(events) != 2 || events[0].Key != a || events[0].Sequence != 1 || events[1].Sequence != 2 {
		t.Fatal("busy bucket lost or reordered events", events)
	}
}

func TestCheckpointWithoutOutboxAtOneByteLimit(t *testing.T) {
	data, err := store.New(store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	m := NewMachineWithBucketLimit(data, &spb.Group{GroupId: "a0", ShardId: "0", Region: "a", MasterRegion: "a"}, 0, 1, nil)
	rev := putEvent(t, m, "k", []byte("value"))
	m = roundTrip(t, m)
	if got := m.data.Peek("k", 0); got.Status != store.GetHit || got.LatestRev != rev || string(got.Version.Data) != "value" {
		t.Fatal("lost accepted write", got)
	}
	if s := m.slots[bucketID("k")].live.stream; s.Sequence != 1 || len(s.Pending) != 0 {
		t.Fatal("lost sequence or created outbound events", s)
	}
}

func TestBucketOutboxLimitAppliesToCheckpoint(t *testing.T) {
	data := func() *store.Store {
		t.Helper()
		s, err := store.New(store.Config{MaxBytes: 2 << 20, MaxValueBytes: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	info := &spb.Group{GroupId: "a0", ShardId: "0", Region: "a", MasterRegion: "a", TargetRegion: "b"}
	defaultLimit := NewMachine(data(), info, 100000, nil)
	configured := NewMachineWithBucketLimit(data(), info, 100000, 1<<20, nil)
	if defaultLimit.RaftConfig() == configured.RaftConfig() {
		t.Fatal("Raft peers could accept different admission limits")
	}
	const wire = 100 << 20
	if err := defaultLimit.ValidateCheckpointBudget(wire); err != nil {
		t.Fatal(err)
	}
	if err := configured.ValidateCheckpointBudget(wire); err == nil {
		t.Fatal("larger outboxes did not raise the checkpoint budget")
	}
	value := make([]byte, 600<<10)
	if _, err := defaultLimit.Put(t.Context(), &pb.PutRequest{Key: "k", Data: value}); status.Code(err) != codes.ResourceExhausted {
		t.Fatal("shard event limit must not raise the default bucket byte limit", err)
	}
	putEvent(t, configured, "k", value)
	checkpoint, err := configured.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := defaultLimit.Restore(checkpoint); err == nil {
		t.Fatal("restored an oversized outbox")
	}
	restored := NewMachineWithBucketLimit(data(), info, 100000, 1<<20, nil)
	if err := restored.Restore(checkpoint); err != nil || restored.pendingCount.Load() != 1 {
		t.Fatal("larger outbox did not survive checkpoint restore", err)
	}
	_, receiver := streamPair(t, data().Config(), 100000)
	batch := &spb.EventBatch{Events: restored.slots[bucketID("k")].live.stream.Pending}
	if _, err := receiver.ApplyBucket(&spb.Command{Route: receiver.local("k"), Request: &spb.Command_Replicate{Replicate: batch}}); status.Code(err) != codes.InvalidArgument {
		t.Fatal("receiver accepted an oversized WAN batch", err)
	}
}
