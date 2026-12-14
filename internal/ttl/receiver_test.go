package ttl

import (
	"context"
	"reflect"
	"testing"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestReceiver(t *testing.T) (*Receiver, *Buffer) {
	t.Helper()

	buffer := NewBuffer(10)
	receiver, err := NewReceiver(ReceiverOptions{
		Region:  "master",
		GroupID: "master/0/1",
		ShardID: 0,
		Buffer:  buffer,
		CanAccept: func() bool {
			return true
		},
		ValidateSource: func(*spb.ReportReadsRequest) error {
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return receiver, buffer
}

func validReadReport() *spb.ReportReadsRequest {
	return &spb.ReportReadsRequest{
		SourceRegion:  "slave",
		SourceGroupId: "slave/0/1",
		SourceNodeId:  "slave-1",
		TargetRegion:  "master",
		TargetGroupId: "master/0/1",
		ShardId:       0,
		BatchId:       "batch-1",
		Touches: []*spb.KeyTouch{
			{Key: "key", ObservedRev: 7},
		},
	}
}

func TestReceiverAcceptsAndDeduplicatesReports(t *testing.T) {
	receiver, buffer := newTestReceiver(t)
	ctx := context.Background()
	req := validReadReport()

	res, err := receiver.ReportReads(ctx, req)
	if err != nil || res.GetAccepted() != 1 {
		t.Fatalf("report: %v, %v", res, err)
	}

	want := []ReadEvent{{Key: "key", ObservedRev: 7}}
	if got := buffer.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("buffer = %+v, want %+v", got, want)
	}

	res, err = receiver.ReportReads(ctx, req)
	if err != nil || res.GetAccepted() != 1 {
		t.Fatalf("retry: %v, %v", res, err)
	}
	if got := buffer.Drain(10); len(got) != 0 {
		t.Fatalf("duplicate entered buffer: %+v", got)
	}

	// Batch IDs from different source nodes must not collide.
	other := validReadReport()
	other.SourceNodeId = "slave-2"
	res, err = receiver.ReportReads(ctx, other)
	if err != nil || res.GetAccepted() != 1 {
		t.Fatalf("another source: %v, %v", res, err)
	}
	if got := buffer.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("another source was ignored: %+v", got)
	}
}

func TestReceiverRejectsInvalidReports(t *testing.T) {
	tests := []struct {
		name   string
		change func(*spb.ReportReadsRequest)
		code   codes.Code
	}{
		{
			"wrong target region",
			func(r *spb.ReportReadsRequest) { r.TargetRegion = "other" },
			codes.FailedPrecondition,
		},
		{
			"wrong target group",
			func(r *spb.ReportReadsRequest) { r.TargetGroupId = "other" },
			codes.FailedPrecondition,
		},
		{
			"wrong shard",
			func(r *spb.ReportReadsRequest) { r.ShardId = 1 },
			codes.FailedPrecondition,
		},
		{
			"empty batch id",
			func(r *spb.ReportReadsRequest) { r.BatchId = "" },
			codes.InvalidArgument,
		},
		{
			"empty observations",
			func(r *spb.ReportReadsRequest) { r.Touches = nil },
			codes.InvalidArgument,
		},
		{
			"invalid second observation",
			func(r *spb.ReportReadsRequest) {
				r.Touches = append(r.Touches, &spb.KeyTouch{
					Key: "another", ObservedRev: 0,
				})
			},
			codes.InvalidArgument,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			receiver, buffer := newTestReceiver(t)
			req := validReadReport()
			tc.change(req)

			_, err := receiver.ReportReads(context.Background(), req)
			if status.Code(err) != tc.code {
				t.Fatalf("error = %v, want %v", err, tc.code)
			}
			if got := buffer.Drain(10); len(got) != 0 {
				t.Fatalf("rejected report changed buffer: %+v", got)
			}
		})
	}
}

func TestReceiverHonorsTopologyChecks(t *testing.T) {
	t.Run("not accepting", func(t *testing.T) {
		receiver, buffer := newTestReceiver(t)
		receiver.opts.CanAccept = func() bool { return false }

		_, err := receiver.ReportReads(context.Background(), validReadReport())
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("inactive receiver accepted report: %v", err)
		}
		if len(buffer.Drain(10)) != 0 {
			t.Fatal("inactive receiver changed buffer")
		}
	})

	t.Run("source rejected", func(t *testing.T) {
		receiver, buffer := newTestReceiver(t)
		receiver.opts.ValidateSource = func(*spb.ReportReadsRequest) error {
			return status.Error(codes.FailedPrecondition, "source rejected")
		}

		_, err := receiver.ReportReads(context.Background(), validReadReport())
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("source rejection was ignored: %v", err)
		}
		if len(buffer.Drain(10)) != 0 {
			t.Fatal("rejected source changed buffer")
		}
	})
}

func TestReceiverRetriesRejectedBatchWithoutLosingObservations(t *testing.T) {
	receiver, _ := newTestReceiver(t)
	buffer := NewBuffer(2)
	receiver.opts.Buffer = buffer

	buffer.Record("key", 1)
	buffer.Record("occupied", 2)

	req := validReadReport()
	req.Touches = append(req.Touches, &spb.KeyTouch{Key: "another", ObservedRev: 8})

	ctx := context.Background()
	if _, err := receiver.ReportReads(ctx, req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected buffer capacity error, got %v", err)
	}

	wantBefore := []ReadEvent{{Key: "key", ObservedRev: 1}, {Key: "occupied", ObservedRev: 2}}
	if got := buffer.Drain(10); !reflect.DeepEqual(got, wantBefore) {
		t.Fatalf("rejected batch changed buffer: %+v", got)
	}

	res, err := receiver.ReportReads(ctx, req)
	if err != nil || res.GetAccepted() != 2 {
		t.Fatalf("retry: %v, %v", res, err)
	}

	wantAfter := []ReadEvent{{Key: "key", ObservedRev: 7}, {Key: "another", ObservedRev: 8}}
	if got := buffer.Drain(10); !reflect.DeepEqual(got, wantAfter) {
		t.Fatalf("retry lost observations: %+v", got)
	}
}
