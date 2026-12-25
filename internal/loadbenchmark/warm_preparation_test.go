package loadbenchmark

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func warmFixture() (*DeploymentReceipt, *Topology) {
	d := &DeploymentReceipt{Requested: DeploymentConfiguration{Regions: 3, Partitions: 1, Replicas: 1}}
	t := &Topology{Ready: true, RoutingMode: routingFixed, PartitionCount: 1, ReplicationTargets: []string{"region-b", "region-c"}, Regions: []RegionStatus{{ID: "region-a", Role: "master", Partitions: []PartitionStatus{{ID: 0, Leader: "region-a-s0-n1", ObservedTerm: "2", Replicas: []ReplicaStatus{{ID: "region-a-s0-n1", Ready: true, Role: "leader"}}}}}}}
	return d, t
}

func metricsFixture(b, c int) string {
	labels := `node_id="region-a-s0-n1",partition="0",region="region-a"`
	return fmt.Sprintf(`# TYPE oracache_raft_is_leader gauge
oracache_raft_is_leader{%[1]s} 1
# TYPE oracache_raft_ready gauge
oracache_raft_ready{%[1]s} 1
# TYPE oracache_raft_term gauge
oracache_raft_term{%[1]s} 2
# TYPE oracache_replication_outbox_pending gauge
oracache_replication_outbox_pending{%[1]s,target_region="region-b"} %[2]d
oracache_replication_outbox_pending{%[1]s,target_region="region-c"} %[3]d
`, labels, b, c)
}

func TestWarmPendingRequiresEveryExpectedQueueAndLeaderReadiness(t *testing.T) {
	d, top := warmFixture()
	leaders, targets, e := managedWarmLeaders(d, top)
	if e != nil || len(leaders) != 1 || len(targets) != 2 {
		t.Fatalf("fixture: %v %v %v", leaders, targets, e)
	}
	value, e := warmPending([]byte(metricsFixture(0, 7)), leaders[0], targets)
	if value != 7 || e != nil {
		t.Fatalf("want seven: %d %v", value, e)
	}
	good := metricsFixture(0, 0)
	for _, tt := range []struct{ name, raw string }{
		{"missing target", strings.ReplaceAll(good, `target_region="region-c"`, `target_region="region-d"`)},
		{"duplicate target", strings.ReplaceAll(good, `target_region="region-c"`, `target_region="region-b"`)},
		{"wrong node", strings.ReplaceAll(good, "region-a-s0-n1", "another-node")},
		{"changed term", strings.ReplaceAll(good, `region="region-a"} 2`, `region="region-a"} 3`)},
		{"not leader", strings.ReplaceAll(good, `region="region-a"} 1`, `region="region-a"} 0`)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, e := warmPending([]byte(tt.raw), leaders[0], targets); e == nil {
				t.Fatal("wrong or incomplete metrics treated as zero")
			}
		})
	}
	// The query cannot follow an unexpected address advertised by CP.
	top.Regions[0].Partitions[0].Leader = "untrusted.example"
	top.Regions[0].Partitions[0].Replicas[0].ID = "untrusted.example"
	if _, _, e := managedWarmLeaders(d, top); e == nil {
		t.Fatal("untrusted host accepted")
	}
}

type warmTransport func(*http.Request) (*http.Response, error)

func (f warmTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestWarmPreparationUsesTwoCompleteZeroObservations(t *testing.T) {
	d, top := warmFixture()
	calls := 0
	svc := Service{deployment: d, run: Run{Topology: top}, client: &http.Client{Transport: warmTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != "http://region-a-s0-n1:28191/metrics" {
			t.Fatalf("unexpected endpoint: %s", r.URL)
		}
		calls++
		pending := 0
		if calls == 1 {
			pending = 3
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(metricsFixture(pending, 0)))}, nil
	})}}
	svc.waitWarmPreparation(t.Context())
	got := svc.run.WarmPreparation
	if calls != 3 || got == nil || got.Status != "settled" || got.ExpectedQueues != 2 || got.Samples != 3 || got.FirstPending == nil || *got.FirstPending != 3 || got.LastPending == nil || *got.LastPending != 0 {
		t.Fatalf("unexpected preparation %+v (%d calls)", got, calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	svc.waitWarmPreparation(ctx)
	if got = svc.run.WarmPreparation; got.Status != "unavailable" || got.LastPending != nil {
		t.Fatalf("cancelled observation invented data: %+v", got)
	}
}
