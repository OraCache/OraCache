package node

import (
	"bytes"
	"context"
	"reflect"
	"testing"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestReadBatchReceiver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	sm := replicationMachine(t, true, 10)
	network := shardraft.NewMemoryNetwork()

	inst, err := shardraft.NewInstance(shardraft.Config{
		RegionID: "a",
		GroupID:  "a/0/1",
		PeerID:   1,
		Peers: []shardraft.Peer{
			{ID: 1, NodeID: "a-1"},
		},
		TickInterval:  10 * time.Millisecond,
		ElectionTicks: 5,
	}, sm, network)
	if err != nil {
		t.Fatal(err)
	}
	if err := network.Register(inst); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- inst.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := inst.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	n := &Node{
		cfg: Config{
			NodeID:  "a-1",
			Region:  "a",
			GroupID: "a/0/1",
			TTL:     time.Minute,
		},
		inst:  inst,
		store: sm.s,
		reads: sm.reads,
	}
	server := &readBatchServer{n: n}

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !n.readBatchingActive() {
		select {
		case <-ctx.Done():
			t.Fatal("leader did not become ready", ctx.Err())
		case <-ticker.C:
		}
	}

	valid := func() *spb.ReportReadsRequest {
		return &spb.ReportReadsRequest{
			SourceRegion:  "a",
			SourceGroupId: "a/0/1",
			SourceNodeId:  "a-1",
			TargetRegion:  "a",
			TargetGroupId: "a/0/1",
			ShardId:       0,
			BatchId:       "batch-1",
			Touches: []*spb.KeyTouch{
				{Key: "key", ObservedRev: 7},
			},
		}
	}

	t.Run("accept and deduplicate", func(t *testing.T) {
		before, err := n.store.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}

		req := valid()
		res, err := server.ReportReads(ctx, req)
		if err != nil || res.GetAccepted() != 1 {
			t.Fatalf("report: %v, %v", res, err)
		}

		want := []readEvent{{Key: "key", ObservedRev: 7}}
		if got := n.reads.drain(10); !reflect.DeepEqual(got, want) {
			t.Fatalf("buffer = %+v, want %+v", got, want)
		}

		// Simulate retry after the first response was lost.
		res, err = server.ReportReads(ctx, req)
		if err != nil || res.GetAccepted() != 1 {
			t.Fatalf("retry: %v, %v", res, err)
		}
		if got := n.reads.drain(10); len(got) != 0 {
			t.Fatalf("duplicate report entered buffer: %+v", got)
		}

		after, err := n.store.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatal("receiving a report directly changed Store")
		}
	})

	t.Run("reject invalid reports", func(t *testing.T) {
		tests := []struct {
			name   string
			change func(*spb.ReportReadsRequest)
			code   codes.Code
		}{
			{
				name: "wrong target region",
				change: func(r *spb.ReportReadsRequest) {
					r.TargetRegion = "other"
				},
				code: codes.FailedPrecondition,
			},
			{
				name: "wrong target group",
				change: func(r *spb.ReportReadsRequest) {
					r.TargetGroupId = "other"
				},
				code: codes.FailedPrecondition,
			},
			{
				name: "wrong shard",
				change: func(r *spb.ReportReadsRequest) {
					r.ShardId = 1
				},
				code: codes.FailedPrecondition,
			},
			{
				name: "wrong source group",
				change: func(r *spb.ReportReadsRequest) {
					r.SourceGroupId = "old-group"
				},
				code: codes.FailedPrecondition,
			},
			{
				name: "unknown source node",
				change: func(r *spb.ReportReadsRequest) {
					r.SourceNodeId = "unknown"
				},
				code: codes.FailedPrecondition,
			},
			{
				name: "empty batch id",
				change: func(r *spb.ReportReadsRequest) {
					r.BatchId = ""
				},
				code: codes.InvalidArgument,
			},
			{
				name: "empty observations",
				change: func(r *spb.ReportReadsRequest) {
					r.Touches = nil
				},
				code: codes.InvalidArgument,
			},
			{
				name: "invalid second observation",
				change: func(r *spb.ReportReadsRequest) {
					r.Touches = append(r.Touches, &spb.KeyTouch{
						Key: "another", ObservedRev: 0,
					})
				},
				code: codes.InvalidArgument,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				req := proto.Clone(valid()).(*spb.ReportReadsRequest)
				tc.change(req)

				_, err := server.ReportReads(ctx, req)
				if status.Code(err) != tc.code {
					t.Fatalf("error = %v, want code %v", err, tc.code)
				}
				if got := n.reads.drain(10); len(got) != 0 {
					t.Fatalf("rejected report changed buffer: %+v", got)
				}
			})
		}
	})

	t.Run("reject on slave", func(t *testing.T) {
		n.cfg.Replication.SourceRegion = "master"
		defer func() { n.cfg.Replication.SourceRegion = "" }()

		_, err := server.ReportReads(ctx, valid())
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("slave accepted report: %v", err)
		}
	})
}
