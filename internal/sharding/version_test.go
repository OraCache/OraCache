package sharding

import (
	"encoding/binary"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	rpb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/protobuf/proto"
)

func TestBucketVersionTransferAndWAN(t *testing.T) {
	src, dst, tr := testMachines(t)
	key := keyIn(0)
	cmd := write(tr.From, []byte("base"))
	cmd.GetPut().Version = new(int64(0))
	base := apply(t, src, cmd).Put
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_BEGIN, nil).Journal)
	tail := write(tr.From, []byte("tail"))
	tail.GetPut().ExpectedRev = &base.Rev
	tail.GetPut().Version = new(int64(7))
	last := apply(t, src, tail).Put
	if last.Status != pb.PutStatus_PUT_STATUS_OK || last.Rev <= base.Rev {
		t.Fatal(last)
	}
	step(t, dst, tr, spb.Control_IMPORT, step(t, src, tr, spb.Control_SEAL, nil).Journal)
	dst = roundTrip(t, dst)
	step(t, dst, tr, spb.Control_ACTIVATE, nil)
	_, replica := streamPair(t, store.Config{}, 10)
	pending, err := dst.pending(&spb.Pending{Region: "b"})
	if err != nil || len(pending.GetPending().GetEvents()) != 2 {
		t.Fatal(pending, err)
	}
	apply(t, replica, &spb.Command{Route: replica.local(key), Request: &spb.Command_Replicate{Replicate: pending.Pending}})
	for _, m := range []*machine{dst, replica} {
		got, err := m.Get(t.Context(), &pb.GetRequest{Key: key, Rev: base.Rev})
		if err != nil || got.Version == nil || *got.Version != 0 || got.LatestRev != last.Rev {
			t.Fatal(got, err)
		}
		got, err = m.GetBorrowed(t.Context(), &pb.GetRequest{Key: key})
		if err != nil || got.GetVersion() != 7 || got.Rev != last.Rev {
			t.Fatal(got, err)
		}
		got, err = m.Get(t.Context(), &pb.GetRequest{Key: key, Rev: last.Rev + 1})
		if err != nil || got.Version != nil || got.LatestRev != last.Rev {
			t.Fatal(got, err)
		}
	}
	stale, err := dst.Put(t.Context(), &pb.PutRequest{Key: key, ExpectedRev: &last.Rev, Version: new(int64(6))})
	if err != nil || stale.Status != pb.PutStatus_PUT_STATUS_CONFLICT || stale.Rev != last.Rev || dst.pendingCount.Load() != 2 {
		t.Fatal(stale, err)
	}
	if _, err := dst.Delete(t.Context(), &pb.DeleteRequest{Key: key, Rev: last.Rev}); err != nil {
		t.Fatal(err)
	}
	miss, err := dst.GetBorrowed(t.Context(), &pb.GetRequest{Key: key})
	if err != nil || miss.Status != pb.GetStatus_GET_STATUS_MISS || miss.Version != nil || miss.LatestRev != last.Rev {
		t.Fatal(miss, err)
	}
	fill, err := dst.Put(t.Context(), &pb.PutRequest{Key: key, ExpectedRev: &miss.LatestRev, Version: new(int64(8))})
	if err != nil || fill.Status != pb.PutStatus_PUT_STATUS_OK || fill.Rev <= last.Rev {
		t.Fatal(fill, err)
	}
}

func TestBucketBatchVersions(t *testing.T) {
	for _, protected := range []bool{false, true} {
		m, _ := streamPair(t, store.Config{MaxVersions: 1, StaleVersionPolicy: store.KeepHistory}, 1)
		req := &rpb.BatchPutWithExpirationRequest{ExpiresAtUnixMs: 100, Request: &pb.BatchPutRequest{Items: []*pb.PutRequest{
			{Key: "k", Version: new(int64(5))},
			{Key: "k", Version: new(int64(5))},
			{Key: "k", Version: new(int64(4))},
			{Key: "k", Version: new(int64(6)), ExpectedRev: new(uint64(0))},
		}}}
		var result proto.Message
		var err error
		if protected {
			req.Request.IdempotencyKey = new("batch")
			m.receiptLimit = 4096
			result, err = m.ApplyIdempotent(req, 0, m.receiptLimit)
		} else {
			result, err = m.BatchPutWithExpiration(req)
		}
		want := &pb.BatchPutResponse{Items: []*pb.PutResponse{
			{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1},
			{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1},
			{Status: pb.PutStatus_PUT_STATUS_IGNORED, Rev: 1},
			{Status: pb.PutStatus_PUT_STATUS_CONFLICT, Rev: 1},
		}}
		if err != nil || !proto.Equal(result, want) || m.pendingCount.Load() != 1 {
			t.Fatalf("protected=%t: %v %v", protected, result, err)
		}
		got, err := m.Get(t.Context(), &pb.GetRequest{Key: "k"})
		if err != nil || got.GetVersion() != 5 {
			t.Fatal(got, err)
		}
	}
}

func TestBucketRestoreBeforeVersions(t *testing.T) {
	m, _ := streamPair(t, store.Config{MaxVersions: 3, MaxBytes: 4096, MaxValueBytes: 256}, 10)
	putEvent(t, m, "k", nil)
	p, err := m.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	// Pre-version bucket snapshots have neither policy nor per-value timestamps.
	legacy := `{"format":5,"config":{"MaxVersions":3,"MaxBytes":4096,"MaxValueBytes":256},"seq":1,"keys":[{"key":"aw==","versions":[{"rev":1,"data":null}],"latest_rev":1,"expires_at":0}]}`
	if err := m.Restore(append(p[:8+binary.BigEndian.Uint64(p)], legacy...)); err != nil {
		t.Fatal(err)
	}
	got, err := m.Get(t.Context(), &pb.GetRequest{Key: "k"})
	if err != nil || got.Status != pb.GetStatus_GET_STATUS_HIT || got.Version != nil || got.LatestRev != 1 {
		t.Fatal(got, err)
	}
}

func TestBucketTimestampPolicy(t *testing.T) {
	for _, policy := range []store.StaleVersionPolicy{store.RejectStale, store.IgnoreStale, store.KeepHistory} {
		m, _ := streamPair(t, store.Config{StaleVersionPolicy: policy}, 1)
		if StoreConfig(m.data.Config()).StaleVersionPolicy != string(policy) {
			t.Fatal(policy)
		}
	}
}
