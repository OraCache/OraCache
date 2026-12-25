package loadbenchmark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	cp "github.com/OraCache/oracache/gen/controlplane/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type regionalGateway struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Routes  string `json:"routes"`
}
type GatewayStatus struct {
	ID              string  `json:"id"`
	Address         string  `json:"address,omitempty"`
	Ready           bool    `json:"ready"`
	RouteRevision   *uint64 `json:"route_revision,omitempty"`
	RoutingRevision *uint64 `json:"routing_revision,omitempty"`
	ReadRoutes      *int    `json:"read_routes,omitempty"`
	WriteRoutes     *int    `json:"write_routes,omitempty"`
	Issue           string  `json:"issue,omitempty"`
}
type ReplicaStatus struct {
	ID      string `json:"id"`
	Ready   bool   `json:"ready"`
	Role    string `json:"role"`
	Address string `json:"address,omitempty"`
	PeerID  string `json:"peer_id,omitempty"`
}
type PartitionStatus struct {
	ID                  uint32          `json:"id"`
	GroupID             string          `json:"group_id"`
	Leader              string          `json:"leader"`
	Replicas            []ReplicaStatus `json:"replicas"`
	ObservedTerm        string          `json:"observed_term,omitempty"`
	MembershipIndex     string          `json:"membership_config_index,omitempty"`
	MembershipTerm      string          `json:"membership_term,omitempty"`
	MembershipConfirmed *bool           `json:"membership_confirmed,omitempty"`
	MembershipJoint     *bool           `json:"membership_joint,omitempty"`
	MembershipMatches   *bool           `json:"membership_matches,omitempty"`
}
type RegionStatus struct {
	ID         string            `json:"id"`
	Role       string            `json:"role"`
	Gateways   []GatewayStatus   `json:"gateways"`
	Partitions []PartitionStatus `json:"partitions"`
}

// RoutingMode describes the actual routing catalog returned by Control Plane.
type RoutingMode string

const (
	routingFixed   RoutingMode = "fixed"
	routingBuckets RoutingMode = "virtual_buckets"
)

type Topology struct {
	RoutingMode        RoutingMode    `json:"routing_mode,omitempty"`
	RoutingRevision    uint64         `json:"routing_revision,omitempty"`
	Ready              bool           `json:"ready"`
	Revision           uint64         `json:"revision"`
	PartitionCount     uint32         `json:"partition_count"`
	Regions            []RegionStatus `json:"regions"`
	ReplicationTargets []string       `json:"replication_targets"`
	Error              string         `json:"error,omitempty"`
}

func (s *Service) ConfigureTopology(cpAddr, gatewaysJSON, proxiesJSON string) error {
	if cpAddr == "" {
		if gatewaysJSON != "" || proxiesJSON != "" {
			return errors.New("missing BENCHMARK_CP_ADDR")
		}
		return nil
	}
	if err := json.Unmarshal([]byte(gatewaysJSON), &s.gateways); err != nil {
		return fmt.Errorf("regional gateways: %w", err)
	}
	if proxiesJSON != "" {
		if err := json.Unmarshal([]byte(proxiesJSON), &s.replicationProxies); err != nil {
			return fmt.Errorf("replication proxies: %w", err)
		}
	}
	if len(s.gateways) < 1 || len(s.gateways) > 4 {
		return errors.New("expected 1–4 configured regions")
	}
	for id, gs := range s.gateways {
		if id == "" || len(gs) < 1 || len(gs) > 2 {
			return errors.New("invalid gateway list")
		}
		for _, g := range gs {
			u, e := url.Parse(g.Routes)
			if g.ID == "" || g.Address == "" || e != nil || u.Host == "" || u.Scheme != "http" || u.User != nil {
				return errors.New("invalid regional gateway endpoint")
			}
		}
	}
	for id, ps := range s.replicationProxies {
		if _, ok := s.gateways[id]; !ok || len(ps) == 0 || len(ps) > 16 {
			return errors.New("invalid replication proxy region")
		}
		for i, p := range ps {
			u, e := url.Parse(p)
			if e != nil || u.Host == "" || u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
				return errors.New("invalid replication proxy endpoint")
			}
			ps[i] = strings.TrimRight(p, "/")
		}
	}
	conn, err := grpc.NewClient(cpAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	s.cpConn = conn
	s.cp = cp.NewControlPlaneAPIClient(conn)
	return nil
}
func (s *Service) CloseTopology() {
	if s.cpConn != nil {
		_ = s.cpConn.Close()
	}
}
func (s *Service) topology(ctx context.Context) Topology {
	t := Topology{Regions: []RegionStatus{}, ReplicationTargets: []string{}}
	if s.cp == nil {
		t.Error = "Topology unavailable: control plane not configured"
		return t
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := s.cp.GetConfig(ctx, &cp.GetConfigRequest{NodeId: "oracache-load", Kind: cp.AgentKind_AGENT_KIND_GATEWAY})
	if err != nil || res.GetConfig() == nil {
		t.Error = "control plane live topology not available"
		return t
	}
	c := res.GetConfig()
	t.Revision = c.GetRevision()
	t.RoutingMode = routingFixed
	if res.GetTopology() != nil {
		t.RoutingMode = routingBuckets
		t.RoutingRevision = res.GetTopology().GetRevision()
	}
	t.PartitionCount = c.GetPartitionCount()
	master, masterCount := "", 0
	for _, region := range c.GetRegions() {
		if region.GetRole() == cp.RegionRole_REGION_ROLE_MASTER {
			master, masterCount = region.GetRegionId(), masterCount+1
		}
	}
	addresses := make(map[string]map[string]string)
	for _, node := range c.GetNodes() {
		if addresses[node.GetRegion()] == nil {
			addresses[node.GetRegion()] = make(map[string]string)
		}
		addresses[node.GetRegion()][node.GetNodeId()] = node.GetAddress()
	}
	leaders := make(map[string]map[uint32]routeLeader)
	for _, part := range c.GetPartitions() {
		region := part.GetRegion()
		if leaders[region] == nil {
			leaders[region] = make(map[uint32]routeLeader)
		}
		node := part.GetLeaderNodeId()
		leaders[region][part.GetPartitionId()] = routeLeader{NodeID: node, Region: region, Address: addresses[region][node]}
	}
	t.Ready = t.Revision > 0 && t.PartitionCount > 0 && masterCount == 1 && len(c.GetRegions()) == len(s.gateways)
	for _, region := range c.GetRegions() {
		id := region.GetRegionId()
		role := "slave"
		if region.GetRole() == cp.RegionRole_REGION_ROLE_MASTER {
			role = "master"
		} else if region.GetRole() != cp.RegionRole_REGION_ROLE_SLAVE {
			role = "unknown"
			t.Ready = false
		}
		r := RegionStatus{ID: id, Role: role, Gateways: []GatewayStatus{}, Partitions: []PartitionStatus{}}
		for _, p := range c.GetPartitions() {
			if p.GetRegion() != id {
				continue
			}
			part := PartitionStatus{ID: p.GetPartitionId(), GroupID: p.GetGroupId(), Leader: p.GetLeaderNodeId(),
				Replicas: []ReplicaStatus{}, ObservedTerm: strconv.FormatUint(p.GetObservedTerm(), 10)}
			if !p.GetReady() || !p.GetReadable() || part.Leader == "" || part.GroupID == "" || (role == "master" && !p.GetWritable()) {
				t.Ready = false
			}
			ready := map[string]bool{}
			for _, n := range p.GetReadyReplicaNodeIds() {
				ready[n] = true
			}
			// Applied membership is independent of the assignment. A stable demo
			// benchmark requires a confirmed non-joint composition, not inferred
			// follower roles or merely a responding leader.
			var membership *cp.GroupMembership
			for _, m := range c.GetMemberships() {
				if m.GetGroupId() == p.GetGroupId() && m.GetRegion() == id && m.GetPartitionId() == part.ID {
					if membership != nil {
						membership = nil
						break
					}
					membership = m
				}
			}
			confirmed := membership != nil && membership.GetConfirmed()
			joint := membership != nil && membership.GetJoint()
			members := make(map[string]*cp.GroupMember)
			if membership != nil {
				part.MembershipIndex = strconv.FormatUint(membership.GetConfigIndex(), 10)
				part.MembershipTerm = strconv.FormatUint(membership.GetTerm(), 10)
				for _, member := range membership.GetMembers() {
					members[member.GetNodeId()] = member
				}
			}
			matches := confirmed && len(members) == len(p.GetReplicaNodeIds()) && len(members) == len(membership.GetMembers())
			assigned := make(map[string]bool)
			for _, n := range p.GetReplicaNodeIds() {
				m, found := members[n]
				if !found || assigned[n] {
					matches = false
				}
				assigned[n] = true
				rr := "unknown"
				if confirmed && found {
					switch {
					case m.GetLearner():
						rr = "learner"
					case m.GetOutgoingVoter() && !m.GetVoter():
						rr = "outgoing_voter"
					case m.GetVoter():
						rr = "follower"
					}
				}
				if n == part.Leader {
					rr = "leader"
				}
				if rr == "unknown" {
					matches = false
				}
				replica := ReplicaStatus{ID: n, Ready: ready[n], Role: rr, Address: addresses[id][n]}
				if confirmed && found {
					replica.PeerID = strconv.FormatUint(m.GetPeerId(), 10)
				}
				part.Replicas = append(part.Replicas, replica)
			}
			part.MembershipConfirmed, part.MembershipJoint, part.MembershipMatches = &confirmed, &joint, &matches
			if !confirmed || joint || !matches || p.GetObservedTerm() == 0 || membership.GetTerm() != p.GetObservedTerm() || !members[part.Leader].GetVoter() {
				t.Ready = false
			}
			sort.Slice(part.Replicas, func(i, j int) bool { return part.Replicas[i].ID < part.Replicas[j].ID })
			r.Partitions = append(r.Partitions, part)
		}
		if len(r.Partitions) != int(t.PartitionCount) {
			t.Ready = false
		}
		sort.Slice(r.Partitions, func(i, j int) bool { return r.Partitions[i].ID < r.Partitions[j].ID })
		for _, gw := range s.gateways[id] {
			status := s.gatewayStatus(ctx, gw, id, master, t, leaders[id], leaders[master])
			r.Gateways = append(r.Gateways, status)
			if !status.Ready {
				t.Ready = false
			}
		}
		if len(r.Gateways) == 0 {
			t.Ready = false
		}
		if role == "slave" && len(s.replicationProxies[id]) > 0 {
			t.ReplicationTargets = append(t.ReplicationTargets, id)
		}
		t.Regions = append(t.Regions, r)
	}
	sort.Strings(t.ReplicationTargets)
	sort.Slice(t.Regions, func(i, j int) bool { return t.Regions[i].ID < t.Regions[j].ID })
	if !t.Ready {
		t.Error = "waiting for serving CP and gateway routes in all configured regions"
	}
	return t
}

type routeLeader struct {
	NodeID  string
	Address string
	Region  string
}

type gatewayMap struct {
	Revision         uint64                 `json:"revision"`
	TopologyRevision uint64                 `json:"topology_revision"`
	Region           string                 `json:"local_region"`
	Master           string                 `json:"master_region"`
	Partitions       uint32                 `json:"partition_count"`
	Read             map[uint32]routeLeader `json:"read_routes"`
	Write            map[uint32]routeLeader `json:"write_routes"`
}

func matchesLeaderMap(observed, expected map[uint32]routeLeader, partitions uint32) bool {
	if len(observed) != int(partitions) || len(expected) != int(partitions) {
		return false
	}
	for id, want := range expected {
		got, ok := observed[id]
		if !ok || want.NodeID == "" || got.NodeID != want.NodeID || got.Region != want.Region ||
			want.Address == "" || got.Address != want.Address {
			return false
		}
	}
	return true
}

// gatewayStatus checks the actual routing map against the same CP live-view.
// For fixed sharding all read and write leaders must match; for virtual
// buckets retain the catalog checks (the map alone is not bucket coverage).
func (s *Service) gatewayStatus(ctx context.Context, g regionalGateway, id, master string, topology Topology, local, writes map[uint32]routeLeader) GatewayStatus {
	out := GatewayStatus{ID: g.ID, Address: g.Address, Issue: "routes_unavailable"}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.Routes, nil)
	if err != nil {
		return out
	}
	res, err := s.client.Do(req)
	if err != nil {
		return out
	}
	defer res.Body.Close()
	var r gatewayMap
	if res.StatusCode != 200 || json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&r) != nil {
		return out
	}
	readCount, writeCount := len(r.Read), len(r.Write)
	out.RouteRevision, out.RoutingRevision, out.ReadRoutes, out.WriteRoutes = &r.Revision, &r.TopologyRevision, &readCount, &writeCount
	switch {
	case master == "" || r.Region != id || r.Master != master:
		out.Issue = "route_region_mismatch"
	case r.Revision != topology.Revision || r.TopologyRevision != topology.RoutingRevision:
		out.Issue = "route_revision_mismatch"
	case r.Partitions != topology.PartitionCount || readCount != int(topology.PartitionCount) || writeCount != int(topology.PartitionCount):
		out.Issue = "route_count_mismatch"
	case topology.RoutingMode == routingFixed && !matchesLeaderMap(r.Read, local, topology.PartitionCount):
		out.Issue = "read_leader_mismatch"
	case topology.RoutingMode == routingFixed && !matchesLeaderMap(r.Write, writes, topology.PartitionCount):
		out.Issue = "write_leader_mismatch"
	default:
		out.Ready, out.Issue = true, ""
	}
	return out
}

// All observations are canonicalized by region, shard, replica and configured
// gateway order. Compare actual leaders, terms, membership and readiness too;
// equality is evidence only at the two observed endpoints, not continuous.
func sameTopology(a, b *Topology) bool {
	return a != nil && b != nil && a.Ready && b.Ready && reflect.DeepEqual(a, b)
}
