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
	ID    string `json:"id"`
	Ready bool   `json:"ready"`
}
type ReplicaStatus struct {
	ID    string `json:"id"`
	Ready bool   `json:"ready"`
	Role  string `json:"role"`
}
type PartitionStatus struct {
	ID       uint32          `json:"id"`
	GroupID  string          `json:"group_id"`
	Leader   string          `json:"leader"`
	Replicas []ReplicaStatus `json:"replicas"`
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
	t.Ready = t.PartitionCount > 0 && len(c.GetRegions()) == len(s.gateways)
	for _, region := range c.GetRegions() {
		id := region.GetRegionId()
		role := "slave"
		if region.GetRole() == cp.RegionRole_REGION_ROLE_MASTER {
			role = "master"
		} else if region.GetRole() != cp.RegionRole_REGION_ROLE_SLAVE {
			t.Ready = false
		}
		r := RegionStatus{ID: id, Role: role, Gateways: []GatewayStatus{}, Partitions: []PartitionStatus{}}
		for _, p := range c.GetPartitions() {
			if p.GetRegion() != id {
				continue
			}
			part := PartitionStatus{ID: p.GetPartitionId(), GroupID: p.GetGroupId(), Leader: p.GetLeaderNodeId(), Replicas: []ReplicaStatus{}}
			if !p.GetReady() || !p.GetReadable() || (role == "master" && !p.GetWritable()) {
				t.Ready = false
			}
			ready := map[string]bool{}
			for _, n := range p.GetReadyReplicaNodeIds() {
				ready[n] = true
			}
			learners := map[string]bool{}
			for _, m := range c.GetMemberships() {
				if m.GetGroupId() == p.GetGroupId() && m.GetConfirmed() {
					for _, member := range m.GetMembers() {
						if member.GetLearner() {
							learners[member.GetNodeId()] = true
						}
					}
				}
			}
			for _, n := range p.GetReplicaNodeIds() {
				rr := "follower"
				if learners[n] {
					rr = "learner"
				}
				if n == part.Leader {
					rr = "leader"
				}
				part.Replicas = append(part.Replicas, ReplicaStatus{n, ready[n], rr})
			}
			sort.Slice(part.Replicas, func(i, j int) bool { return part.Replicas[i].ID < part.Replicas[j].ID })
			r.Partitions = append(r.Partitions, part)
		}
		if len(r.Partitions) != int(t.PartitionCount) {
			t.Ready = false
		}
		sort.Slice(r.Partitions, func(i, j int) bool { return r.Partitions[i].ID < r.Partitions[j].ID })
		for _, gw := range s.gateways[id] {
			ok := s.gatewayReady(ctx, gw, id, t.Revision, t.PartitionCount)
			r.Gateways = append(r.Gateways, GatewayStatus{gw.ID, ok})
			if !ok {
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
func (s *Service) gatewayReady(ctx context.Context, g regionalGateway, id string, revision uint64, partitions uint32) bool {
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, g.Routes, nil)
	if e != nil {
		return false
	}
	res, e := s.client.Do(req)
	if e != nil {
		return false
	}
	defer res.Body.Close()
	var r struct {
		Revision   uint64                     `json:"revision"`
		Region     string                     `json:"local_region"`
		Partitions uint32                     `json:"partition_count"`
		Read       map[string]json.RawMessage `json:"read_routes"`
		Write      map[string]json.RawMessage `json:"write_routes"`
	}
	return res.StatusCode == 200 && json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&r) == nil && r.Revision == revision && r.Region == id && r.Partitions == partitions && len(r.Read) == int(partitions) && len(r.Write) == int(partitions)
}

func sameTopology(a, b *Topology) bool {
	if a == nil || b == nil || a.Revision != b.Revision || a.RoutingMode != b.RoutingMode || a.RoutingRevision != b.RoutingRevision || a.PartitionCount != b.PartitionCount || len(a.Regions) != len(b.Regions) || !reflect.DeepEqual(a.ReplicationTargets, b.ReplicationTargets) {
		return false
	}
	for i, ar := range a.Regions {
		br := b.Regions[i]
		if ar.ID != br.ID || ar.Role != br.Role || len(ar.Gateways) != len(br.Gateways) || len(ar.Partitions) != len(br.Partitions) {
			return false
		}
		for j, ag := range ar.Gateways {
			if ag.ID != br.Gateways[j].ID {
				return false
			}
		}
		for j, ap := range ar.Partitions {
			bp := br.Partitions[j]
			if ap.ID != bp.ID || ap.GroupID != bp.GroupID || len(ap.Replicas) != len(bp.Replicas) {
				return false
			}
			for k, rep := range ap.Replicas {
				if rep.ID != bp.Replicas[k].ID {
					return false
				}
			}
		}
	}
	return true
}
