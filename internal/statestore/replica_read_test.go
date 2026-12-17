package statestore_test

import (
	"errors"
	"testing"
	"time"

	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/statestore"
)

func TestReplicaReadsWaitForMasterAfterControlPlaneAndGatewayRestart(t *testing.T) {
	ctx := t.Context()
	config := cpconfigtest.ConfigWithCount(1, 1)
	now := time.Now()
	start := func() (*statestore.MemoryStore, *gateway.Router) {
		t.Helper()
		cp := statestore.NewMemory()
		if err := cp.ApplyConfig(ctx, config); err != nil {
			t.Fatal(err)
		}
		router, err := gateway.NewRouter("us")
		if err != nil {
			t.Fatal(err)
		}
		return cp, router
	}
	beat := func(cp *statestore.MemoryStore, region string, index uint64, reads map[string]bool) {
		t.Helper()
		member := func(id uint64, suffix string) cpconfig.GroupMember {
			node, _ := config.NodeByID(region + suffix)
			return cpconfig.GroupMember{
				PeerID: id, NodeID: node.ID, Address: node.Address, RaftAddress: "http://" + node.Address + "/raft", Voter: true,
			}
		}
		_, err := cp.UpsertHeartbeat(ctx, statestore.Heartbeat{
			NodeID: region + "-1", Region: region, ReceivedAt: now,
			Partitions: []statestore.PartitionStatus{{
				Role: statestore.RaftRoleLeader, Term: 2, AppliedIndex: index, CommitIndex: index,
				LeaderID: region + "-1", Ready: true, ReplicaReads: reads,
				Membership: &cpconfig.GroupMembership{
					GroupID: region + "/0/1", Region: region, ReporterID: 1, Index: 3,
					Members: []cpconfig.GroupMember{member(1, "-1"), member(2, "-2")},
				},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	refresh := func(cp *statestore.MemoryStore, router *gateway.Router) {
		t.Helper()
		view, err := cp.LiveConfig(ctx, now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if view.MissingReplicaHeartbeats {
			t.Fatal("expected a view ready for publishing")
		}
		if err := router.ApplyView(view.Config); err != nil {
			t.Fatal(err)
		}
	}
	checkRoute := func(router *gateway.Router, region string) {
		t.Helper()
		leader, err := router.GetLeader(0)
		if err != nil || leader.Region != region {
			t.Fatalf("want route to %s, got %+v and %v", region, leader, err)
		}
	}

	cp, router := start()
	beat(cp, "us", 6, nil)
	beat(cp, "eu", 6, map[string]bool{"us": true})
	refresh(cp, router)
	checkRoute(router, "eu")

	cp, router = start()
	beat(cp, "us", 6, nil)
	refresh(cp, router)
	if _, err := router.GetLeader(0); !errors.Is(err, gateway.ErrNoLeader) {
		t.Fatalf("replica became readable without a master decision: %v", err)
	}
	beat(cp, "eu", 7, map[string]bool{"us": true})
	refresh(cp, router)
	checkRoute(router, "eu")
	beat(cp, "eu", 8, map[string]bool{"us": false})
	refresh(cp, router)
	checkRoute(router, "us")
}
