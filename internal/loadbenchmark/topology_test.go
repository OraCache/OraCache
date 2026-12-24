package loadbenchmark

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestFixedGatewayObservationRejectsStaleWrongLeaderAndWrongRegion(t *testing.T) {
	local := map[uint32]routeLeader{0: {NodeID: "b-1", Region: "b", Address: "b-1:28091"}}
	master := map[uint32]routeLeader{0: {NodeID: "a-1", Region: "a", Address: "a-1:28091"}}
	base := gatewayMap{Revision: 7, Region: "b", Master: "a", Partitions: 1, Read: local, Write: master}
	for _, tc := range []struct {
		name, issue string
		change      func(*gatewayMap)
	}{
		{name: "all observed leaders match", change: func(*gatewayMap) {}},
		{name: "catalog stale", issue: "route_revision_mismatch", change: func(m *gatewayMap) { m.Revision-- }},
		{name: "wrong master", issue: "route_region_mismatch", change: func(m *gatewayMap) { m.Master = "b" }},
		{name: "count only not enough", issue: "read_leader_mismatch", change: func(m *gatewayMap) { m.Read = map[uint32]routeLeader{1: local[0]} }},
		{name: "wrong leader", issue: "read_leader_mismatch", change: func(m *gatewayMap) {
			m.Read = map[uint32]routeLeader{0: {NodeID: "b-2", Region: "b", Address: "b-2:28091"}}
		}},
		{name: "wrong leader address", issue: "read_leader_mismatch", change: func(m *gatewayMap) {
			m.Read = map[uint32]routeLeader{0: {NodeID: "b-1", Region: "b", Address: "stale:28091"}}
		}},
		{name: "wrong write region", issue: "write_leader_mismatch", change: func(m *gatewayMap) { m.Write = local }},
		{name: "missing writes", issue: "route_count_mismatch", change: func(m *gatewayMap) { m.Write = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := base
			tc.change(&m)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(m)
			}))
			defer server.Close()
			s := &Service{client: server.Client()}
			got := s.gatewayStatus(context.Background(), regionalGateway{ID: "b-gw", Address: "b-gw:28080", Routes: server.URL}, "b", "a", Topology{Revision: 7, PartitionCount: 1, RoutingMode: routingFixed}, local, master)
			if got.Ready != (tc.issue == "") || got.Issue != tc.issue || got.RouteRevision == nil || *got.RouteRevision != m.Revision || got.ReadRoutes == nil || *got.ReadRoutes != len(m.Read) || got.WriteRoutes == nil || *got.WriteRoutes != len(m.Write) {
				t.Fatalf("unexpected observation: %+v", got)
			}
		})
	}
}

func TestFixedLeaderMapRequiresObservedCPAddress(t *testing.T) {
	expected := map[uint32]routeLeader{0: {NodeID: "leader", Region: "a"}}
	actual := map[uint32]routeLeader{0: {NodeID: "leader", Region: "a", Address: "leader:28091"}}
	if matchesLeaderMap(actual, expected, 1) {
		t.Fatal("cannot confirm exact fixed route without the CP leader address")
	}
}

func TestTopologyEqualityIncludesTermLeaderMembershipAndGatewayObservation(t *testing.T) {
	before := Topology{Ready: true, Revision: 1, RoutingMode: routingFixed, PartitionCount: 1,
		Regions: []RegionStatus{{ID: "a", Role: "master", Gateways: []GatewayStatus{{ID: "gw", Ready: true}}, Partitions: []PartitionStatus{
			{ID: 0, GroupID: "a0", Leader: "a1", ObservedTerm: "2", MembershipIndex: "15", Replicas: []ReplicaStatus{{ID: "a1", Ready: true, Role: "leader"}, {ID: "a2", Ready: true, Role: "follower"}}},
		}}}}
	clone := func() Topology {
		raw, _ := json.Marshal(before)
		var out Topology
		_ = json.Unmarshal(raw, &out)
		return out
	}
	identical := clone()
	if !sameTopology(&before, &identical) {
		t.Fatal("identical observed topology must match")
	}
	for _, mutate := range []func(*Topology){
		func(t *Topology) { t.Regions[0].Partitions[0].ObservedTerm = "3" },
		func(t *Topology) { t.Regions[0].Partitions[0].Leader = "a2" },
		func(t *Topology) { t.Regions[0].Partitions[0].MembershipIndex = "16" },
		func(t *Topology) { t.Regions[0].Partitions[0].Replicas[1].Ready = false },
		func(t *Topology) { t.Regions[0].Partitions[0].Replicas[1].Role = "learner" },
		func(t *Topology) { t.Regions[0].Gateways[0].Ready = false },
		func(t *Topology) { t.RoutingRevision++ },
	} {
		after := clone()
		mutate(&after)
		if sameTopology(&before, &after) {
			t.Fatalf("different observed topology incorrectly matched: %+v", after)
		}
	}
	// Old journals lack the newer optional evidence; decoding and re-encoding
	// must not manufacture false reports for those legacy records.
	old := `{"ready":true,"revision":1,"partition_count":1,"regions":[{"id":"a","role":"master","gateways":[{"id":"g","ready":true}],"partitions":[{"id":0,"group_id":"p0","leader":"n","replicas":[{"id":"n","ready":true,"role":"leader"}]}]}],"replication_targets":[]}`
	var legacy Topology
	if err := json.Unmarshal([]byte(old), &legacy); err != nil {
		t.Fatal(err)
	}
	output, _ := json.Marshal(legacy)
	var got, expected map[string]any
	_ = json.Unmarshal(output, &got)
	_ = json.Unmarshal([]byte(old), &expected)
	if string(output) != old {
		// The order of JSON fields is not a measurement; all values must remain.
		gotJSON, _ := json.Marshal(got)
		expectedJSON, _ := json.Marshal(expected)
		if string(gotJSON) != string(expectedJSON) {
			t.Fatalf("legacy record altered: %s", output)
		}
	}
}
