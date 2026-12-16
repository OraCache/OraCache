package node

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/ttl"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/OraCache/oracache/internal/cpagent"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
)

func TestReplicationRoutesFollowCPPlacement(t *testing.T) {
	holder := cpconfig.NewHolder()
	n := &Node{cfg: Config{NodeID: "eu-1", Region: "eu", ShardID: 0, Replication: replication.Config{TargetRegions: []string{"us"}}}}
	var err error
	n.agent, err = cpagent.New(cpagent.Options{NodeID: "eu-1", Region: "eu", Client: noControlPlaneIO{}, Statuses: n, Holder: holder})
	if err != nil {
		t.Fatal(err)
	}
	if got := n.replicationAddresses("us"); len(got) != 0 {
		t.Fatal("must wait for CP", got)
	}
	c := cpconfigtest.Config(1)
	c.Nodes = append(c.Nodes, cpconfig.Node{ID: "us-other", Region: "us", Address: "other-shard:1234"})
	c.Partitions[3].ReplicaNodeIDs = append(c.Partitions[3].ReplicaNodeIDs, "us-other") // shard 1 only
	if err := holder.Apply(c); err != nil {
		t.Fatal(err)
	}
	if got, want := n.replicationAddresses("us"), []string{"10.0.1.1:7000", "10.0.1.2:7000"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("routes %v, want %v", got, want)
	}
	next := c.Clone()
	next.Revision++
	next.Nodes[3].Address = "new-us-2:8000"
	next.Partitions[1].LeaderNodeID = "us-2"
	if err := holder.Apply(next); err != nil {
		t.Fatal(err)
	}
	if got, want := n.replicationAddresses("us"), []string{"new-us-2:8000", "10.0.1.1:7000"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("updated routes %v, want %v", got, want)
	}
	next = next.Clone()
	next.Revision++
	next.Nodes[3].State = cpconfig.NodeStateDraining
	if err := holder.Apply(next); err != nil {
		t.Fatal(err)
	}
	if got, want := n.replicationAddresses("us"), []string{"10.0.1.1:7000"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("draining routes %v, want %v", got, want)
	}
	n.cfg.ShardID = 99
	if got := n.replicationAddresses("us"); len(got) != 0 {
		t.Fatal("must not use another shard", got)
	}
	n.cfg.ShardID = 0
	next = next.Clone()
	next.Revision++
	next.Regions[0].Role, next.Regions[1].Role = cpconfig.RegionRoleSlave, cpconfig.RegionRoleMaster
	for i := range next.Partitions {
		next.Partitions[i].Writable = false
	}
	if err := holder.Apply(next); err != nil {
		t.Fatal(err)
	}
	if got := n.replicationAddresses("us"); len(got) != 0 {
		t.Fatal("old master must stop sending", got)
	}
}

func TestOutgoingReplicationRequiresControlPlane(t *testing.T) {
	_, err := New(Config{
		NodeID: "a-1", Region: "a", GroupID: "a/0/test",
		Replication: replication.Config{TargetRegions: []string{"b"}},
	})
	if err == nil || !strings.Contains(err.Error(), "outgoing replication requires Control Plane") {
		t.Fatalf("expected missing CP error, got %v", err)
	}
}

func TestReadBatchReceiverTopology(t *testing.T) {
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
	server, err := ttl.NewReceiver(ttl.ReceiverOptions{
		Region:         n.cfg.Region,
		GroupID:        n.cfg.GroupID,
		ShardID:        n.cfg.ShardID,
		Buffer:         n.reads,
		CanAccept:      n.readBatchingActive,
		ValidateSource: n.validateReadReportSource,
	})
	if err != nil {
		t.Fatal(err)
	}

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

	t.Run("accept voting member without changing store", func(t *testing.T) {
		before, err := n.store.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}

		res, err := server.ReportReads(ctx, valid())
		if err != nil || res.GetAccepted() != 1 {
			t.Fatalf("report from voting member: %v, %v", res, err)
		}

		n.reads.Drain(10)

		after, err := n.store.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatal("receiving a report directly changed Store")
		}
	})

	t.Run("reject invalid source", func(t *testing.T) {
		tests := []struct {
			name   string
			change func(*spb.ReportReadsRequest)
		}{
			{
				name: "wrong source group",
				change: func(r *spb.ReportReadsRequest) {
					r.SourceGroupId = "old-group"
				},
			},
			{
				name: "unknown source node",
				change: func(r *spb.ReportReadsRequest) {
					r.SourceNodeId = "unknown"
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				req := valid()
				tc.change(req)

				_, err := server.ReportReads(ctx, req)
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("invalid source accepted: %v", err)
				}
				if got := n.reads.Drain(10); len(got) != 0 {
					t.Fatalf("rejected source changed buffer: %+v", got)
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
