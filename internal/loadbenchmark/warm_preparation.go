package loadbenchmark

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// WarmPreparation records the observed source replication queue before timing.
// A settled queue is not proof of cache residency or strong consistency.
type WarmPreparation struct {
	Status         string  `json:"status"`
	WaitMS         float64 `json:"wait_ms"`
	Samples        int     `json:"samples"`
	ExpectedQueues int     `json:"expected_queues"`
	FirstPending   *uint64 `json:"first_pending,omitempty"`
	LastPending    *uint64 `json:"last_pending,omitempty"`
}

const warmPreparationDeadline = 8 * time.Second
const warmPreparationPoll = 250 * time.Millisecond
const maxNodeMetricsBytes = 1 << 20

type warmLeader struct {
	node  string
	shard uint32
	term  string
}

// Managed fixtures generate these exact internal Docker DNS names. Never
// request an address supplied by the browser or a generic CP address.
func managedWarmLeaders(d *DeploymentReceipt, t *Topology) ([]warmLeader, []string, error) {
	if d == nil || d.Requested.Regions == 1 {
		return nil, nil, nil
	}
	if t == nil || !t.Ready || t.RoutingMode != routingFixed || int(t.PartitionCount) != d.Requested.Partitions || len(t.ReplicationTargets) != d.Requested.Regions-1 {
		return nil, nil, errors.New("warm topology unavailable")
	}
	targets := make([]string, 0, d.Requested.Regions-1)
	for i := 1; i < d.Requested.Regions; i++ {
		name := fmt.Sprintf("region-%c", 'a'+i)
		n := 0
		for _, r := range t.ReplicationTargets {
			if r == name {
				n++
			}
		}
		if n != 1 {
			return nil, nil, errors.New("unexpected replication target")
		}
		targets = append(targets, name)
	}
	leaders := make([]warmLeader, 0, d.Requested.Partitions)
	seen := map[uint32]bool{}
	for _, r := range t.Regions {
		if r.ID != "region-a" || r.Role != "master" {
			continue
		}
		for _, p := range r.Partitions {
			if p.ID >= t.PartitionCount || seen[p.ID] {
				return nil, nil, errors.New("unexpected master partition")
			}
			seen[p.ID] = true
			term, e := strconv.ParseUint(p.ObservedTerm, 10, 64)
			if e != nil || term == 0 {
				return nil, nil, errors.New("unknown leader term")
			}
			found := false
			for i := 1; i <= d.Requested.Replicas; i++ {
				name := fmt.Sprintf("region-a-s%d-n%d", p.ID, i)
				if p.Leader != name {
					continue
				}
				for _, v := range p.Replicas {
					if v.ID == name && v.Ready && v.Role == "leader" {
						found = true
						break
					}
				}
			}
			if !found {
				return nil, nil, errors.New("unexpected leader identity")
			}
			leaders = append(leaders, warmLeader{node: p.Leader, shard: p.ID, term: p.ObservedTerm})
		}
	}
	if len(leaders) != d.Requested.Partitions {
		return nil, nil, errors.New("incomplete source leaders")
	}
	return leaders, targets, nil
}

func matchingGauge(f *dto.MetricFamily, expected map[string]string) (float64, error) {
	if f == nil || f.GetType() != dto.MetricType_GAUGE {
		return 0, errors.New("missing gauge")
	}
	n := 0
	var v float64
	for _, m := range f.GetMetric() {
		labels := m.GetLabel()
		if len(labels) != len(expected) {
			continue
		}
		match := true
		seen := map[string]bool{}
		for _, l := range labels {
			if val, ok := expected[l.GetName()]; !ok || val != l.GetValue() || seen[l.GetName()] {
				match = false
				break
			}
			seen[l.GetName()] = true
		}
		if match && m.Gauge != nil {
			n++
			v = m.GetGauge().GetValue()
		}
	}
	if n != 1 || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > float64(1<<53) || math.Trunc(v) != v {
		return 0, errors.New("invalid or incomplete gauge")
	}
	return v, nil
}

func warmPending(raw []byte, leader warmLeader, targets []string) (uint64, error) {
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, e := parser.TextToMetricFamilies(bytes.NewReader(raw))
	if e != nil {
		return 0, e
	}
	labels := map[string]string{"node_id": leader.node, "region": "region-a", "partition": strconv.FormatUint(uint64(leader.shard), 10)}
	for _, g := range []string{"oracache_raft_is_leader", "oracache_raft_ready"} {
		v, e := matchingGauge(families[g], labels)
		if e != nil || v != 1 {
			return 0, errors.New("source leader not ready")
		}
	}
	term, e := matchingGauge(families["oracache_raft_term"], labels)
	if e != nil || strconv.FormatUint(uint64(term), 10) != leader.term {
		return 0, errors.New("source leader changed")
	}
	var total uint64
	for _, target := range targets {
		labels["target_region"] = target
		v, e := matchingGauge(families["oracache_replication_outbox_pending"], labels)
		if e != nil {
			return 0, e
		}
		total += uint64(v)
	}
	return total, nil
}

func (s *Service) sourcePending(ctx context.Context, leaders []warmLeader, targets []string) (uint64, error) {
	// The manager's topology permits at most 4 master shards; one bounded
	// scrape per observed leader, outside the measured interval.
	type result struct {
		n   uint64
		err error
	}
	results := make([]result, len(leaders))
	var wg sync.WaitGroup
	for i, l := range leaders {
		wg.Go(func() {
			req, e := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+l.node+":28191/metrics", nil)
			if e != nil {
				results[i].err = e
				return
			}
			r, e := s.client.Do(req)
			if e != nil {
				results[i].err = e
				return
			}
			defer r.Body.Close()
			b, e := io.ReadAll(io.LimitReader(r.Body, maxNodeMetricsBytes+1))
			if e != nil || len(b) > maxNodeMetricsBytes || r.StatusCode != http.StatusOK {
				results[i].err = errors.New("source metrics unavailable")
				return
			}
			results[i].n, results[i].err = warmPending(b, l, targets)
		})
	}
	wg.Wait()
	var total uint64
	for _, r := range results {
		if r.err != nil {
			return 0, r.err
		}
		total += r.n
	}
	return total, nil
}

// waitWarmPreparation runs only for managed multi-region fixed fixtures. It
// waits for two complete zero-outbox observations, or publishes an honest
// incomplete result when the bounded wait ends. No cache writes or rate caps.
func (s *Service) waitWarmPreparation(ctx context.Context) {
	if s.deployment == nil || s.deployment.Requested.Regions == 1 {
		return
	}
	start := time.Now()
	observation := WarmPreparation{Status: "unavailable"}
	defer func() {
		observation.WaitMS = float64(time.Since(start)) / float64(time.Millisecond)
		s.mu.Lock()
		s.run.WarmPreparation = &observation
		s.mu.Unlock()
	}()
	leaders, targets, e := managedWarmLeaders(s.deployment, s.run.Topology)
	if e != nil {
		return
	}
	observation.ExpectedQueues = len(leaders) * len(targets)
	bounded, cancel := context.WithTimeout(ctx, warmPreparationDeadline)
	defer cancel()
	zeros := 0
	for bounded.Err() == nil {
		value, e := s.sourcePending(bounded, leaders, targets)
		if e != nil {
			observation.Status = "unavailable"
			zeros = 0
		} else {
			observation.Samples++
			if observation.FirstPending == nil {
				observation.FirstPending = new(value)
			}
			observation.LastPending = new(value)
			observation.Status = "pending"
			if value == 0 {
				zeros++
				if zeros >= 2 {
					observation.Status = "settled"
					return
				}
			} else {
				zeros = 0
			}
		}
		select {
		case <-bounded.Done():
			return
		case <-time.After(warmPreparationPoll):
		}
	}
}
