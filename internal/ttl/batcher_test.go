package ttl

import (
	"context"
	"io"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type batcherTestRaft struct {
	limit int
	apply func(context.Context, *spb.TouchBatchRequest) (*spb.TouchBatchResponse, error)
}

func (r *batcherTestRaft) Status() shardraft.Status {
	return shardraft.Status{Running: true, Ready: true, Member: true}
}
func (r *batcherTestRaft) MaxRequestBytes() int { return r.limit }
func (r *batcherTestRaft) TouchBatch(ctx context.Context, req *spb.TouchBatchRequest) (*spb.TouchBatchResponse, error) {
	if r.apply != nil {
		return r.apply(ctx, req)
	}
	return &spb.TouchBatchResponse{}, nil
}

func newTestBatcher(t *testing.T, limit int) (*Batcher, *batcherTestRaft) {
	t.Helper()
	raft := &batcherTestRaft{limit: limit}
	b, err := NewBatcher(BatcherOptions{
		NodeID: "node", Region: "master", GroupID: "group", TTL: time.Minute,
		Buffer: NewBuffer(DefaultBufferCapacity), Raft: raft,
		ResolveTarget:   func(uint32) (Target, bool) { return Target{Region: "master", GroupID: "group"}, true },
		CanApplyLocally: func() bool { return true },
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return b, raft
}

type reportCall struct {
	req  *spb.ReportReadsRequest
	peer string
	done chan error
}

type reportServer struct {
	spb.UnimplementedReadBatchServiceServer
	calls chan reportCall
}

func (s *reportServer) ReportReads(ctx context.Context, req *spb.ReportReadsRequest) (*spb.ReportReadsResponse, error) {
	p, _ := peer.FromContext(ctx)
	call := reportCall{req, p.Addr.String(), make(chan error, 1)}
	select {
	case s.calls <- call:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case err := <-call.done:
		return &spb.ReportReadsResponse{Accepted: uint32(len(req.Touches))}, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestBatcherSeparatesMasterOwnersDuringMove(t *testing.T) {
	// Only two touches fit. A retry must stay ahead of the unsent third key.
	b, _ := newTestBatcher(t, 1024)
	firstKey, movedKey, tail := strings.Repeat("a", 400), strings.Repeat("b", 400), strings.Repeat("c", 400)
	var moved, offline atomic.Bool
	b.opts.Region, b.opts.TTL = "secondary", 0
	b.opts.Owner = func(key string) uint32 {
		if moved.Load() && (key == movedKey || key == "new") {
			return 1
		}
		return 0
	}
	targets := []Target{{Region: "master", GroupID: "a0"}, {Region: "master", GroupID: "a1"}}
	calls := make([]chan reportCall, len(targets))
	for i := range targets {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		calls[i] = make(chan reportCall)
		targets[i].Addresses = []string{l.Addr().String()}
		srv := grpc.NewServer()
		spb.RegisterReadBatchServiceServer(srv, &reportServer{calls: calls[i]})
		go srv.Serve(l)
		t.Cleanup(srv.Stop)
	}
	b.opts.ResolveTarget = func(id uint32) (Target, bool) {
		if id == 0 && offline.Load() {
			return Target{}, false
		}
		return targets[id], true
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	stopped := make(chan struct{})
	defer func() {
		cancel()
		<-stopped
	}()
	b.opts.Buffer.Record(firstKey, 1)
	b.opts.Buffer.Record(movedKey, 2)
	b.opts.Buffer.Record(tail, 3)
	go func() {
		defer close(stopped)
		b.Run(ctx)
	}()
	receive := func(id int) reportCall {
		t.Helper()
		select {
		case c := <-calls[id]:
			return c
		case <-ctx.Done():
			t.Fatalf("no report for %s", targets[id].GroupID)
			return reportCall{}
		}
	}

	first := receive(0)
	if len(first.req.Touches) != 2 {
		t.Fatal(first.req)
	}
	// Only the second key moved. Its new owner is already reachable
	// while discovery still has no addresses for the old owner.
	offline.Store(true)
	moved.Store(true)
	first.done <- status.Error(codes.Unavailable, "election")
	other := receive(1)
	if other.req.TargetGroupId != "a1" || other.req.ShardId != 0 || len(other.req.Touches) != 1 ||
		other.req.Touches[0].Key != movedKey || other.req.Touches[0].ObservedRev != 2 {
		t.Fatal(other.req)
	}
	other.done <- nil

	// Fresh reads for a1 must progress while a0 has an outstanding RPC.
	offline.Store(false)
	blocked := receive(0)
	if blocked.req.BatchId == first.req.BatchId || len(blocked.req.Touches) != 2 ||
		blocked.req.Touches[0].Key != firstKey || blocked.req.Touches[1].Key != tail {
		t.Fatal("regrouped batch must keep the original prefix before its tail")
	}
	b.opts.Buffer.Record(firstKey, 4)
	b.opts.Buffer.Record("new", 5)
	fresh := receive(1)
	if len(fresh.req.Touches) != 1 || fresh.req.Touches[0].Key != "new" || fresh.peer != other.peer {
		t.Fatal("lost read or replaced the connection to a1", fresh.req)
	}
	fresh.done <- nil
	blocked.done <- status.Error(codes.Unavailable, "still electing")
	retry := receive(0)
	if !proto.Equal(retry.req, blocked.req) || retry.peer != first.peer {
		t.Fatal("retry changed the pending batch or reconnected to a0", retry.req)
	}
	retry.done <- nil
	last := receive(0)
	if len(last.req.Touches) != 1 || last.req.Touches[0].ObservedRev != 4 {
		t.Fatal("lost newer read while retrying", last.req)
	}
	last.done <- nil
}

func TestBatcherFullBufferStillAdmitsReadsForReadyOwners(t *testing.T) {
	b, _ := newTestBatcher(t, 1024)
	buf := NewBuffer(2)
	b.opts.Buffer = buf
	b.opts.Owner = func(key string) uint32 {
		if strings.HasPrefix(key, "busy") {
			return 0
		}
		return 1
	}

	// A group waiting for discovery occupies every slot, even after the
	// burst has stopped. A ready group must still make progress.
	buf.Record("busy-old", 1)
	buf.Record("busy-next", 2)
	waiting := []ReadEvent{{Key: "busy-first", ObservedRev: 1}}
	b.collect(waiting, nil)
	if buf.Record("busy-more", 3) || !buf.Record("ready", 4) {
		t.Fatal("no room for a ready owner behind a stalled one")
	}
	if !buf.Record("busy-next", 5) || !buf.Record("ready", 6) {
		t.Fatal("full buffer rejected a newer observation of an existing key")
	}
	if keys, dropped, refused := buf.ObservationStats(); keys != 2 || dropped != 2 || refused != 0 {
		t.Fatalf("after rejecting one observation and displacing another: keys=%d dropped=%d refused=%d", keys, dropped, refused)
	}

	// Once resolved, the same group may still be busy with its first RPC.
	pending := map[uint32]*delivery{0: {}}
	got := b.collect(nil, pending)
	if len(got) != 1 || len(got[1]) != 1 || got[1][0] != (ReadEvent{"ready", 6}) {
		t.Fatal("ready observations blocked by an outstanding RPC", got)
	}
	delete(pending, 0)
	got = b.collect(nil, pending)
	if len(got) != 1 || len(got[0]) != 1 || got[0][0] != (ReadEvent{"busy-next", 5}) {
		t.Fatal("only the oldest stalled observation may be displaced", got)
	}
}

func TestBatcherSplitsByWireAndCountLimits(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		limit, count, keyBytes int
	}{
		{"raft", 256, 10, 100},
		{"report", 32 << 20, 1000, 17000},
		{"count", 32 << 20, MaxBatchSize + 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _ := newTestBatcher(t, tc.limit)
			events := make([]ReadEvent, tc.count)
			for i := range events {
				events[i] = ReadEvent{Key: strings.Repeat("k", tc.keyBytes), ObservedRev: uint64(i + 1)}
			}
			remaining := events
			delivered, batches := 0, 0
			ids := make(map[string]bool)
			for len(remaining) > 0 {
				report, rest := b.nextBatch(Target{Region: "master", GroupID: "group"}, remaining)
				if report == nil || len(report.Touches) == 0 {
					t.Fatal("observations were discarded")
				}
				if len(report.Touches) > MaxBatchSize {
					t.Fatal("too many touches")
				}
				if ids[report.BatchId] {
					t.Fatal("batch ID reused for another chunk")
				}
				ids[report.BatchId] = true
				wire, err := proto.Marshal(report)
				if err != nil || len(wire) > MaxReadReportBytes {
					t.Fatalf("report size = %d, error = %v", len(wire), err)
				}
				command := &spb.TouchBatchRequest{Touches: report.Touches, ExpiresAtUnixMs: math.MaxInt64}
				wire, err = proto.Marshal(command)
				if err != nil || len(wire) > tc.limit {
					t.Fatalf("command size = %d, error = %v", len(wire), err)
				}
				for _, touch := range report.Touches {
					want := events[delivered]
					if touch.Key != want.Key || touch.ObservedRev != want.ObservedRev {
						t.Fatalf("lost or reordered event %d", delivered)
					}
					delivered++
				}
				batches++
				remaining = rest
			}
			if delivered != len(events) || batches < 2 {
				t.Fatalf("delivered %d events in %d batches", delivered, batches)
			}
		})
	}
}

func TestBatcherAllowsExactRequestLimit(t *testing.T) {
	event := ReadEvent{Key: "key", ObservedRev: 7}
	limit := proto.Size(&spb.TouchBatchRequest{
		Touches: []*spb.KeyTouch{{Key: event.Key, ObservedRev: event.ObservedRev}}, ExpiresAtUnixMs: math.MaxInt64,
	})
	b, _ := newTestBatcher(t, limit)
	report, rest := b.nextBatch(Target{Region: "master", GroupID: "group"}, []ReadEvent{event, event})
	if report == nil || len(report.Touches) != 1 || len(rest) != 1 {
		t.Fatalf("exact-limit batch = %v, remaining = %v", report, rest)
	}
}

func TestLocalRetryKeepsDeadlineAndUnsentTail(t *testing.T) {
	b, raft := newTestBatcher(t, 128)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first, second := strings.Repeat("a", 80), strings.Repeat("b", 80)
	b.opts.Buffer.Record(first, 1)
	b.opts.Buffer.Record(second, 2)
	var attempts []*spb.TouchBatchRequest
	raft.apply = func(_ context.Context, req *spb.TouchBatchRequest) (*spb.TouchBatchResponse, error) {
		attempts = append(attempts, req)
		switch len(attempts) {
		case 1:
			return nil, status.Error(codes.Unavailable, "retry")
		case 3:
			cancel()
		}
		return &spb.TouchBatchResponse{}, nil
	}
	b.Run(ctx)
	if len(attempts) != 3 || !proto.Equal(attempts[0], attempts[1]) ||
		attempts[0].Touches[0].Key != first || attempts[2].Touches[0].Key != second {
		t.Fatal("retry changed the deadline or lost the remaining key", attempts)
	}
}

func TestBatcherSkipsOversizedObservationAndContinues(t *testing.T) {
	b, _ := newTestBatcher(t, 128)
	large := ReadEvent{Key: strings.Repeat("k", 256), ObservedRev: 1}
	small := ReadEvent{Key: "small", ObservedRev: 2}
	report, rest := b.nextBatch(Target{Region: "master", GroupID: "group"}, []ReadEvent{large, small})
	if report == nil || len(report.Touches) != 1 || report.Touches[0].Key != "small" || len(rest) != 0 {
		t.Fatalf("oversized key blocked a valid observation: %v, remaining = %v", report, rest)
	}
	report, rest = b.nextBatch(Target{Region: "master", GroupID: "group"}, []ReadEvent{large})
	if report != nil || len(rest) != 0 {
		t.Fatal("oversized-only batch must not be retried")
	}
}
