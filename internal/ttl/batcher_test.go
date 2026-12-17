package ttl

import (
	"context"
	"io"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/shardraft"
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
		ResolveTarget:   func() (Target, bool) { return Target{Region: "master", GroupID: "group"}, true },
		CanApplyLocally: func() bool { return true },
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return b, raft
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
