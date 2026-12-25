package console

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	cp "github.com/OraCache/oracache/gen/controlplane/v1"
)

type sample struct {
	Metric map[string]string `json:"metric"`
	Value  []json.RawMessage `json:"value"`
}

type snapshot struct {
	At         time.Time                  `json:"at"`
	TopologyAt time.Time                  `json:"topology_at"`
	Control    string                     `json:"control"`
	Docker     string                     `json:"docker"`
	Monitoring string                     `json:"monitoring"`
	Grafana    string                     `json:"grafana"`
	Config     json.RawMessage            `json:"config"`
	Routes     map[string]json.RawMessage `json:"routes"`
	Metrics    []sample                   `json:"metrics"`
	Containers []containerSummary         `json:"containers"`
}

type event struct {
	At     time.Time `json:"at"`
	Source string    `json:"source"`
	Title  string    `json:"title"`
	Detail string    `json:"detail"`
}

func monitoringQuery() string {
	var expressions []string
	for name, expression := range map[string]string{
		"up":                                  `up{job="storage-node"}`,
		"oracache_raft_commit_index":          "oracache_raft_commit_index",
		"oracache_raft_applied_index":         "oracache_raft_applied_index",
		"oracache_raft_follower_lag_entries":  "oracache_raft_follower_lag_entries",
		"oracache_storage_accounted_bytes":    "oracache_storage_accounted_bytes",
		"oracache_storage_budget_bytes":       "oracache_storage_budget_bytes",
		"oracache_replication_outbox_pending": "oracache_replication_outbox_pending",
		"oracache_replication_outbox_limit":   "oracache_replication_outbox_limit",
		"console_rpc_rps":                     `sum(rate(oracache_cache_rpc_total{job="api-gateway"}[1m]))`,
		"console_rpc_p95":                     `histogram_quantile(0.95,sum by (le) (rate(oracache_cache_rpc_duration_seconds_bucket{job="api-gateway"}[1m]))) >= 0`,
	} {
		expressions = append(expressions, fmt.Sprintf(`label_replace(%s,"console_metric","%s","__name__",".*")`, expression, name))
	}
	sort.Strings(expressions)
	return strings.Join(expressions, " or ")
}

var metricQuery = monitoringQuery()

func liveViewRequest() *cp.GetConfigRequest {
	return &cp.GetConfigRequest{NodeId: "oracache-console", Kind: cp.AgentKind_AGENT_KIND_GATEWAY}
}

func (s *Server) getSnapshot(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()
	view := s.snapshot
	events := append([]event{}, s.events...)
	s.mu.RUnlock()
	for _, operation := range s.journal.list() {
		if operation.State == complete || operation.State == failed || operation.State == unknown {
			events = append(events, event{operation.Updated, "Lifecycle journal", operation.Request.Action + " · " + operation.State,
				operation.Request.Group})
		}
	}
	slices.SortStableFunc(events, func(a, b event) int { return b.At.Compare(a.At) })
	events = events[:min(80, len(events))]
	respond(w, http.StatusOK, struct {
		snapshot
		Events []event `json:"events"`
	}{view, events})
}

func (s *Server) fetch(ctx context.Context, endpoint string, dest any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("configure HTTP request: %w", err)
	}
	return getJSON(req, s.http, dest)
}

func (s *Server) refresh(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 3500*time.Millisecond)
	defer cancel()
	s.mu.RLock()
	old := s.snapshot
	s.mu.RUnlock()
	next := snapshot{At: time.Now().UTC(), TopologyAt: old.TopologyAt, Config: old.Config,
		Routes: make(map[string]json.RawMessage)}
	var current *cp.ClusterConfig
	var dockerEvents []event
	var hasDockerEvents bool
	var polls sync.WaitGroup
	polls.Go(func() {
		result, err := s.cp.GetConfig(ctx, liveViewRequest())
		switch {
		case err != nil:
			next.Control = "unavailable"
		case result.GetConfig() == nil:
			next.Control = "waiting for heartbeat"
		default:
			current = result.GetConfig()
			next.Control = "connected"
			next.Config = marshal(current)
			next.TopologyAt = time.Now().UTC()
		}
	})
	polls.Go(func() {
		next.Docker = "unavailable"
		if s.cfg.Provisioner == "" {
			next.Docker = "disabled"
			return
		}
		if err := s.providerGet(ctx, "/containers", &next.Containers); err == nil {
			next.Docker = "connected"
			if !old.At.IsZero() && time.Since(old.At) <= 50*time.Second {
				hasDockerEvents = s.providerGet(ctx, "/events?since="+url.QueryEscape(old.At.Format(time.RFC3339Nano)), &dockerEvents) == nil
			}
		}
	})
	polls.Go(func() {
		next.Monitoring = "unavailable"
		if s.cfg.Prometheus == "" {
			next.Monitoring = "disabled"
			return
		}
		var response struct {
			Status string
			Data   struct{ Result []sample }
		}
		if err := s.fetch(ctx, s.cfg.Prometheus+"/api/v1/query?query="+url.QueryEscape(metricQuery), &response); err == nil && response.Status == "success" {
			next.Monitoring = "connected"
			next.Metrics = response.Data.Result
		}
	})
	polls.Go(func() {
		target := s.cfg.GrafanaProbe
		if target == "" {
			next.Grafana = "unmonitored"
			return
		}
		var health struct{ Database string }
		next.Grafana = "unavailable"
		if err := s.fetch(ctx, target+"/api/health", &health); err == nil && health.Database == "ok" {
			next.Grafana = "connected"
		}
	})
	var routeMu sync.Mutex
	for _, region := range s.cfg.Regions {
		if region.Routes == "" {
			continue
		}
		polls.Go(func() {
			var routes json.RawMessage
			if err := s.fetch(ctx, region.Routes, &routes); err == nil {
				routeMu.Lock()
				next.Routes[region.ID] = routes
				routeMu.Unlock()
			}
		})
	}
	polls.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordChanges(old, next, current, hasDockerEvents)
	for _, item := range dockerEvents {
		if !slices.Contains(s.events, item) {
			s.events = append([]event{item}, s.events...)
		}
	}
	s.events = s.events[:min(80, len(s.events))]
	s.snapshot = next
}

func (s *Server) recordChanges(old, next snapshot, current *cp.ClusterConfig, hasDockerEvents bool) {
	if old.At.IsZero() {
		return
	}
	add := func(source, title, detail string) {
		s.events = append([]event{{next.At, source, title, detail}}, s.events...)
		if len(s.events) > 80 {
			s.events = s.events[:80]
		}
	}
	if old.Control != next.Control {
		add("Control Plane", "Control Plane "+next.Control, "Connection status changed")
	}
	if old.Docker != next.Docker {
		add("Docker", "Docker "+next.Docker, "Connection status changed")
	}
	if !hasDockerEvents && old.Docker == "connected" && next.Docker == "connected" {
		previous := make(map[string]containerSummary)
		for _, c := range old.Containers {
			previous[c.ID] = c
		}
		for _, c := range next.Containers {
			p, existed := previous[c.ID]
			switch {
			case !existed:
				add("Docker observation", "Container discovered", c.Name+" · "+c.State)
			case p.State != c.State:
				add("Docker observation", "Container "+c.State, c.Name)
			}
			delete(previous, c.ID)
		}
		for _, c := range previous {
			add("Docker observation", "Container disappeared", c.Name)
		}
	}
	if current == nil || len(old.Config) == 0 {
		return
	}
	var previous cp.ClusterConfig
	if err := unmarshalProto(old.Config, &previous); err != nil {
		return
	}
	leaders := make(map[string]string)
	for _, group := range previous.Partitions {
		leaders[group.GetGroupId()] = group.GetLeaderNodeId()
	}
	for _, group := range current.Partitions {
		if oldLeader, known := leaders[group.GetGroupId()]; known && oldLeader != group.GetLeaderNodeId() {
			add("CP observation", "Raft leader changed", fmt.Sprintf("%s: %s → %s", group.GetRegion(), oldLeader, group.GetLeaderNodeId()))
		}
	}
	index := make(map[string]uint64)
	for _, group := range previous.Memberships {
		index[group.GetGroupId()] = group.GetConfigIndex()
	}
	for _, group := range current.Memberships {
		if group.GetConfirmed() && index[group.GetGroupId()] != group.GetConfigIndex() {
			add("CP observation", "Membership confirmed", group.GetGroupId())
		}
	}
	nodes := make(map[string]string)
	for _, node := range previous.Nodes {
		nodes[node.GetNodeId()] = node.GetState()
	}
	for _, node := range current.Nodes {
		if prior, known := nodes[node.GetNodeId()]; known && prior != node.GetState() {
			add("CP observation", "Node "+node.GetState(), node.GetNodeId())
		}
	}
}

func sortContainers(items []containerSummary) {
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
}
