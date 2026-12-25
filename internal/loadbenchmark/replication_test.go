package loadbenchmark

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/partition"
	"google.golang.org/grpc"
)

type fakeRegionalStore struct {
	mu   sync.Mutex
	data map[string][]byte
}
type fakeRegionalGW struct {
	pb.UnimplementedCacheGatewayServer
	region            string
	store             *fakeRegionalStore
	wrong             bool
	wrongRoute        bool
	oversizedInstance bool
	partitions        uint32
	blockGet          chan struct{}
	blockOnce         sync.Once
}

func (g *fakeRegionalGW) instance(key string) string {
	if g.oversizedInstance {
		return strings.Repeat("x", maxEvidenceIDJSONBytes+1)
	}
	if g.partitions == 0 {
		return ""
	}
	shard := partition.Of(key, g.partitions)
	if g.wrongRoute {
		shard = (shard + 1) % g.partitions
	}
	return fmt.Sprintf("%s-s%d-n1", g.region, shard)
}

func (g *fakeRegionalGW) Put(_ context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	g.store.mu.Lock()
	defer g.store.mu.Unlock()
	g.store.data[r.Key] = r.Data
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1, ServedBy: &pb.ServedBy{Region: g.region, Instance: g.instance(r.Key)}}, nil
}
func (g *fakeRegionalGW) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	if g.blockGet != nil {
		g.blockOnce.Do(func() { close(g.blockGet) })
		<-ctx.Done()
		return nil, ctx.Err()
	}
	g.store.mu.Lock()
	defer g.store.mu.Unlock()
	v := g.store.data[r.Key]
	if !r.GetHints().GetLocalOnly() || r.GetHints().GetPreferRegion() != g.region {
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
	}
	if g.wrong {
		v = []byte("bad")
	}
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, Data: v, ServedBy: &pb.ServedBy{Region: g.region, Instance: g.instance(r.Key)}}, nil
}
func fakeGatewayAddress(t *testing.T, g *fakeRegionalGW) string {
	t.Helper()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	s := grpc.NewServer()
	pb.RegisterCacheGatewayServer(s, g)
	go s.Serve(l)
	t.Cleanup(s.Stop)
	return l.Addr().String()
}
func TestReplicationProbeValidatesLocalPayload(t *testing.T) {
	for _, wrong := range []bool{false, true} {
		store := &fakeRegionalStore{data: map[string][]byte{}}
		a := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-a", store: store})
		b := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-b", store: store, wrong: wrong})
		svc, e := New("http://localhost:8080")
		if e != nil {
			t.Fatal(e)
		}
		svc.gateways = map[string][]regionalGateway{"region-a": {{Address: a}}, "region-b": {{Address: b}}}
		svc.run.Topology = &Topology{Ready: true, Regions: []RegionStatus{{ID: "region-a", Role: "master"}, {ID: "region-b", Role: "slave"}}}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		e = svc.replicate(ctx, Settings{Requests: 3}, "test")
		cancel()
		r := svc.current()
		if r.WriteAck.Success != 3 || r.Completed != 3 || len(r.ReplicationResults) != 1 {
			t.Fatalf("unexpected probe: %+v", r)
		}
		if len(r.WriteObservations) != 3 {
			t.Fatalf("missing individual observations: %+v", r.WriteObservations)
		}
		for i, write := range r.WriteObservations {
			if write.Number != i+1 || !write.AckOK || write.AckMS == nil || *write.AckMS <= 0 || len(write.Deliveries) != 1 || write.Deliveries[0].Region != "region-b" {
				t.Fatalf("invalid write observation: %+v", write)
			}
			delivery := write.Deliveries[0]
			if wrong && (delivery.State != deliveryMismatch || delivery.ObservedMS != nil) {
				t.Fatalf("mismatch was reported as delivery: %+v", delivery)
			}
			if !wrong && (delivery.State != deliveryConfirmed || delivery.ObservedMS == nil || *delivery.ObservedMS <= 0) {
				t.Fatalf("delivery observation absent: %+v", delivery)
			}
		}
		result := r.ReplicationResults[0]
		if wrong {
			if e == nil || result.Mismatches != 3 || result.Delivered != 0 {
				t.Fatalf("mismatch ignored %+v %v", result, e)
			}
		} else {
			if e != nil || result.Delivered != 3 || result.Mismatches != 0 || result.Timeouts != 0 || result.P95MS <= 0 {
				t.Fatalf("unexpected result %+v %v", result, e)
			}
		}
	}
}

func fixedTestTopology(count uint32) *Topology {
	topology := &Topology{Ready: true, RoutingMode: routingFixed, PartitionCount: count}
	for i, region := range []string{"region-a", "region-b"} {
		role := "master"
		if i == 1 {
			role = "slave"
		}
		r := RegionStatus{ID: region, Role: role}
		for shard := range count {
			node := fmt.Sprintf("%s-s%d-n1", region, shard)
			r.Partitions = append(r.Partitions, PartitionStatus{ID: shard, Leader: node, Replicas: []ReplicaStatus{{ID: node, Ready: true, Role: "leader"}}})
		}
		topology.Regions = append(topology.Regions, r)
	}
	return topology
}

func TestReplicationKeyCoverage(t *testing.T) {
	topology := fixedTestTopology(4)
	counts := [4]int{}
	seen := map[string]bool{}
	for n := range 17 {
		key, planned, err := replicationKey(topology, "test-run", n)
		if err != nil || planned == nil || *planned != uint32(n%4) || partition.Of(key, 4) != *planned || seen[key] {
			t.Fatalf("invalid key plan on %d: %s %v %v", n, key, planned, err)
		}
		seen[key] = true
		counts[*planned]++
	}
	if counts != [4]int{5, 4, 4, 4} {
		t.Fatalf("unbalanced: %v", counts)
	}
	topology.RoutingMode = routingBuckets
	_, planned, err := replicationKey(topology, "dynamic", 0)
	if err != nil || planned != nil {
		t.Fatalf("dynamic catalog must not claim fixed target: %v %v", planned, err)
	}
}

func TestReplicationProbeValidatesActualServingShard(t *testing.T) {
	for _, wrong := range []string{"", "master", "slave"} {
		t.Run(wrong, func(t *testing.T) {
			store := &fakeRegionalStore{data: map[string][]byte{}}
			a := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-a", store: store, partitions: 2, wrongRoute: wrong == "master"})
			b := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-b", store: store, partitions: 2, wrongRoute: wrong == "slave"})
			svc, err := New("http://localhost:8080")
			if err != nil {
				t.Fatal(err)
			}
			svc.gateways = map[string][]regionalGateway{"region-a": {{Address: a}}, "region-b": {{Address: b}}}
			svc.run.Topology = fixedTestTopology(2)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			err = svc.replicate(ctx, Settings{Requests: 4}, "balanced")
			run := svc.current()
			if run.ReplicationPlan == nil || run.ReplicationPlan.Protocol != replicationProtocol || run.ReplicationPlan.ShardStrategy != "fixed_round_robin" || run.ReplicationPlan.ConnectMS == nil || run.ReplicationPlan.PollIntervalMS != 20 {
				t.Fatalf("missing protocol: %+v", run.ReplicationPlan)
			}
			if len(run.WriteObservations) != 4 {
				t.Fatalf("missing observations: %+v", run)
			}
			for n, write := range run.WriteObservations {
				if write.PartitionID == nil || *write.PartitionID != uint32(n%2) || write.AckRevision != "1" {
					t.Fatalf("missing route/revision: %+v", write)
				}
				expectedMaster := fmt.Sprintf("region-a-s%d-n1", n%2)
				expectedSlave := fmt.Sprintf("region-b-s%d-n1", n%2)
				delivery := write.Deliveries[0]
				switch wrong {
				case "master":
					if write.AckOK || write.AckError != "route" || write.AckInstance == expectedMaster || delivery.State != deliveryNotAttempted {
						t.Fatalf("bad master route accepted: %+v", write)
					}
				case "slave":
					if !write.AckOK || write.AckInstance != expectedMaster || delivery.State != deliveryMismatch || delivery.Reason != "route" || delivery.Instance == expectedSlave || delivery.ObservedMS != nil {
						t.Fatalf("bad slave route accepted: %+v", write)
					}
				default:
					if !write.AckOK || write.AckInstance != expectedMaster || delivery.State != deliveryConfirmed || delivery.Instance != expectedSlave || delivery.Revision != "1" || delivery.ProbeAttempts < 1 {
						t.Fatalf("valid local route rejected: %+v", write)
					}
				}
			}
			if (wrong == "") != (err == nil) {
				t.Fatalf("wrong outcome %v for %q", err, wrong)
			}
		})
	}
}

func TestReplicationStopDuringLastProbe(t *testing.T) {
	store := &fakeRegionalStore{data: map[string][]byte{}}
	blocked := make(chan struct{})
	a := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-a", store: store, partitions: 1})
	b := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-b", store: store, partitions: 1, blockGet: blocked})
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	svc.gateways = map[string][]regionalGateway{"region-a": {{Address: a}}, "region-b": {{Address: b}}}
	svc.run.Topology = fixedTestTopology(1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- svc.replicate(ctx, Settings{Requests: 1}, "cancel-last") }()
	select {
	case <-blocked:
		cancel()
	case <-ctx.Done():
		t.Fatal("probe did not start")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("stop became error: %v", err)
	}
	run := svc.current()
	if run.WriteAck.Success != 1 || run.ReplicationResults[0].Cancelled != 1 || run.ReplicationResults[0].Timeouts != 0 || run.WriteObservations[0].Deliveries[0].State != deliveryCancelled {
		t.Fatalf("cancellation mislabeled: %+v", run)
	}
}

func TestReplicationThousandSequentialWrites(t *testing.T) {
	store := &fakeRegionalStore{data: map[string][]byte{}}
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	svc.gateways = make(map[string][]regionalGateway)
	topology := &Topology{Ready: true}
	for _, region := range []string{"a", "b", "c", "d"} {
		role := "slave"
		if region == "a" {
			role = "master"
		}
		topology.Regions = append(topology.Regions, RegionStatus{ID: region, Role: role})
		svc.gateways[region] = []regionalGateway{{Address: fakeGatewayAddress(t, &fakeRegionalGW{region: region, store: store})}}
	}
	svc.run.Topology = topology
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := svc.replicate(ctx, Settings{Requests: maxReplicationRequests + 1}, "too-many"); err == nil {
		t.Fatal("out-of-bound request accepted")
	}
	if err := svc.replicate(ctx, Settings{Requests: maxReplicationRequests}, "thousand"); err != nil {
		t.Fatal(err)
	}
	run := svc.current()
	if run.Completed != 1000 || run.WriteAck.Success != 1000 || len(run.WriteObservations) != 1000 || len(store.data) != 1000 {
		t.Fatal("incomplete observation set")
	}
	for i, w := range run.WriteObservations {
		if w.Number != i+1 || !w.AckOK || len(w.Deliveries) != 3 {
			t.Fatalf("invalid write %d", i+1)
		}
		for _, d := range w.Deliveries {
			if d.State != deliveryConfirmed {
				t.Fatalf("invalid delivery: %+v", d)
			}
		}
	}
}

func TestReplicationGlobalDeadlinePreservesPartialThousandWriteTrace(t *testing.T) {
	store := &fakeRegionalStore{data: map[string][]byte{}}
	blocked := make(chan struct{})
	a := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-a", store: store, partitions: 1})
	b := fakeGatewayAddress(t, &fakeRegionalGW{region: "region-b", store: store, partitions: 1, blockGet: blocked})
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	svc.gateways = map[string][]regionalGateway{"region-a": {{Address: a}}, "region-b": {{Address: b}}}
	svc.run.Topology = fixedTestTopology(1)
	// Same parent deadline mechanism as the eighteen-minute run, shortened for this fixture.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	started := time.Now()
	err = svc.replicate(ctx, Settings{Requests: maxReplicationRequests}, "deadline")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("global deadline not honored: %v", err)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatal("deadline did not interrupt probe")
	}
	select {
	case <-blocked:
	default:
		t.Fatal("fixture never reached delivery probe")
	}
	run := svc.current()
	if run.Completed != 1 || len(run.WriteObservations) != 1 || run.WriteAck.Success != 1 ||
		run.ReplicationResults[0].Cancelled != 1 || run.WriteObservations[0].Deliveries[0].State != deliveryCancelled {
		t.Fatalf("partial deadline trace lost or mislabeled: %+v", run)
	}
}

func TestReplicationOversizeEvidenceNotRetainedOrConfirmed(t *testing.T) {
	if boundedEvidenceID(strings.Repeat("x", 159)) || boundedEvidenceID(strings.Repeat("<", 27)) || !boundedEvidenceID(strings.Repeat("x", 158)) {
		t.Fatal("JSON-size bound ignores quoting/escaping")
	}
	store := &fakeRegionalStore{data: map[string][]byte{}}
	a := fakeGatewayAddress(t, &fakeRegionalGW{region: "a", store: store})
	b := fakeGatewayAddress(t, &fakeRegionalGW{region: "b", store: store, oversizedInstance: true})
	svc, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	svc.gateways = map[string][]regionalGateway{"a": {{Address: a}}, "b": {{Address: b}}}
	svc.run.Topology = &Topology{Ready: true, Regions: []RegionStatus{{ID: "a", Role: "master"}, {ID: "b", Role: "slave"}}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := svc.replicate(ctx, Settings{Requests: 1}, "oversize"); err == nil {
		t.Fatal("oversized evidence reported as verified")
	}
	d := svc.current().WriteObservations[0].Deliveries[0]
	if d.State != deliveryMismatch || d.Reason != "evidence_limit" || d.Instance != "" {
		t.Fatalf("invalid evidence retained: %+v", d)
	}
}
