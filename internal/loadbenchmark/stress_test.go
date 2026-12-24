package loadbenchmark

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

func TestStressSettingsBounds(t *testing.T) {
	valid := StressSettings{ReadRPS: 10000, WriteRPS: 500, DurationSec: 10, ReadConcurrency: 128, WriteConcurrency: 16, ReadRegions: []string{"region-a"}, PayloadBytes: 1024}
	if _, err := (Settings{Scenario: "stress", Stress: &valid}).defaults(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*StressSettings){func(v *StressSettings) { v.ReadRPS = 20001 }, func(v *StressSettings) { v.WriteRPS = 2001 }, func(v *StressSettings) { v.DurationSec = 31 }, func(v *StressSettings) { v.DurationSec = 30; v.ReadRPS = 20000 }, func(v *StressSettings) { v.ReadRegions = []string{"a", "a"} }, func(v *StressSettings) { v.ReadRegions = nil }, func(v *StressSettings) { v.ReadConcurrency = 0 }, func(v *StressSettings) { v.PayloadBytes = 4097 }} {
		v := valid
		mutate(&v)
		if _, err := (Settings{Scenario: "stress", Stress: &v}).defaults(); err == nil {
			t.Fatalf("accepted invalid settings %+v", v)
		}
	}
	if _, err := (Settings{Scenario: "stress", Stress: &valid, Network: Network{DBRTTMS: 4}}).defaults(); err == nil {
		t.Fatal("accepted HTTP RTT in native probe")
	}
	write := StressSettings{WriteRPS: 5, DurationSec: 1, WriteConcurrency: 2, PayloadBytes: 64}
	if _, err := (Settings{Scenario: "stress", Stress: &write}).defaults(); err != nil {
		t.Fatal(err)
	}
}
func TestStressScheduleMath(t *testing.T) {
	for _, tc := range []struct {
		elapsed             time.Duration
		rate, planned, want int
	}{{-time.Nanosecond, 1, 1, 0}, {0, 1, 1, 1}, {time.Millisecond, 10000, 10000, 11}, {time.Second - time.Nanosecond, 10000, 10000, 10000}, {time.Second, 10000, 10000, 10000}, {time.Second, 0, 0, 0}} {
		if got := scheduledThrough(tc.elapsed, tc.rate, tc.planned); got != tc.want {
			t.Fatalf("%+v: %d", tc, got)
		}
	}
}
func TestStressConservationAndCancellation(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		v := StressSettings{ReadRPS: 200, WriteRPS: 100, DurationSec: 1, ReadConcurrency: 1, WriteConcurrency: 1, ReadRegions: []string{"a"}, PayloadBytes: 64}
		ctx, cancel := context.WithCancel(context.Background())
		if cancelEarly {
			timer := time.AfterFunc(100*time.Millisecond, cancel)
			defer timer.Stop()
		}
		var result *StressSummary
		call := func(ctx context.Context, n int) stressOutcome {
			select {
			case <-ctx.Done():
				return stressOutcome{cancelled: true}
			case <-time.After(20 * time.Millisecond):
				if n%2 == 0 {
					return stressOutcome{latency: 20}
				}
				return stressOutcome{errorCode: "miss", miss: true}
			}
		}
		err := runStress(ctx, v, *emptyStress(v), call, call, func(s *StressSummary) { result = s })
		cancel()
		if cancelEarly != errors.Is(err, context.Canceled) {
			t.Fatalf("cancel=%v error=%v", cancelEarly, err)
		}
		if result == nil {
			t.Fatal("missing summary")
		}
		if err := validateStressRecord(Run{Settings: Settings{Scenario: "stress", Stress: &v}, Stress: result}); err != nil {
			t.Fatal(err)
		}
		if result.Read.Dropped == 0 || result.Write.Dropped == 0 {
			t.Fatal("saturated streams did not report dropped offers")
		}
		if !cancelEarly && (result.Read.NotScheduled != 0 || result.Write.NotScheduled != 0) {
			t.Fatal("normal duration omitted scheduled offers")
		}
		if cancelEarly && result.Read.NotScheduled == 0 {
			t.Fatal("cancelled session scheduled all offers")
		}
		for _, pair := range []struct {
			stats StressOpStats
			read  bool
		}{{result.Read, true}, {result.Write, false}} {
			var total StressWindowOp
			for _, w := range result.Windows {
				x := w.Write
				if pair.read {
					x = w.Read
				}
				total.Started += x.Started
				total.Success += x.Success
				total.Errors += x.Errors
				total.Cancelled += x.Cancelled
				total.Dropped += x.Dropped
				total.LateDropped += x.LateDropped
				total.CapacityDropped += x.CapacityDropped
			}
			a := pair.stats
			if total.Started != a.Started || total.Success != a.Success || total.Errors != a.Errors || total.Cancelled != a.Cancelled || total.Dropped != a.Dropped || total.LateDropped != a.LateDropped || total.CapacityDropped != a.CapacityDropped {
				t.Fatalf("window totals=%+v stats=%+v", total, a)
			}
		}
	}
}
func TestStressNativeGatewayWriteOnly(t *testing.T) {
	store := &fakeRegionalStore{data: map[string][]byte{}}
	address := fakeGatewayAddress(t, &fakeRegionalGW{region: "a", store: store, partitions: 1})
	s, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	s.gateways = map[string][]regionalGateway{"a": {{Address: address}}}
	s.run.Topology = &Topology{Ready: true, RoutingMode: routingFixed, PartitionCount: 1, Regions: []RegionStatus{{ID: "a", Role: "master", Partitions: []PartitionStatus{{ID: 0, Replicas: []ReplicaStatus{{ID: "a-s0-n1"}}}}}}}
	v := StressSettings{WriteRPS: 20, DurationSec: 1, WriteConcurrency: 2, PayloadBytes: 64}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.stress(ctx, v, "test-stress"); err != nil {
		t.Fatal(err)
	}
	summary := s.current().Stress
	if summary.WriteRegion != "a" || summary.Write.Success == 0 || summary.Write.Errors != 0 || summary.Read.Started != 0 {
		t.Fatalf("%+v", summary)
	}
}

type stressFakeCache struct {
	pb.CacheGatewayClient
	get *pb.GetResponse
	put *pb.PutResponse
}

func (f stressFakeCache) Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error) {
	return f.get, nil
}
func (f stressFakeCache) Put(context.Context, *pb.PutRequest, ...grpc.CallOption) (*pb.PutResponse, error) {
	return f.put, nil
}
func TestStressReadIntegrity(t *testing.T) {
	ctx := context.Background()
	topology := &Topology{}
	key := stressKey{key: "test", data: []byte("ok"), rev: 7}
	local := &pb.ServedBy{Region: "a"}
	for _, tc := range []struct {
		response *pb.GetResponse
		want     string
	}{{&pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 7, Data: []byte("ok"), ServedBy: local}, ""}, {&pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 7, Data: []byte("wrong"), ServedBy: local}, "payload_or_revision"}, {&pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS, ServedBy: local}, "miss"}, {&pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 7, Data: []byte("ok"), ServedBy: &pb.ServedBy{Region: "b"}}, "route"}} {
		c := stressClient{region: "a", client: stressFakeCache{get: tc.response}}
		if got := stressRead(ctx, topology, c, key); got.errorCode != tc.want {
			t.Fatalf("got %+v want %s", got, tc.want)
		}
	}
}

func TestStressDropBreakdown(t *testing.T) {
	c := &stressCollector{start: time.Now(), deadline: time.Now().Add(time.Second)}
	series := stressSeries{jobs: make(chan stressJob, 1), capacity: 1}
	// 10000/s, 10ms elapsed: only the last 5ms of offers are eligible.
	due := scheduledThrough(10*time.Millisecond, 10000, 10000)
	eligible := due - scheduledThrough(10*time.Millisecond-stressSchedulingGrace, 10000, 10000)
	if due != 101 || eligible != 50 {
		t.Fatalf("due=%d eligible=%d", due, eligible)
	}
	c.offer(&series, due, eligible, 10*time.Millisecond)
	a := series.stats
	if a.Started != 1 || a.LateDropped != 51 || a.CapacityDropped != 49 || a.Dropped != 100 {
		t.Fatalf("%+v", a)
	}
	// All remaining due offers at the final cutoff are late, regardless of slots.
	c.offer(&series, due+2, 0, time.Second)
	if series.stats.LateDropped != 53 || series.stats.CapacityDropped != 49 {
		t.Fatalf("%+v", series.stats)
	}
}
func TestStressLegacyDropRecords(t *testing.T) {
	v := StressSettings{WriteRPS: 1, DurationSec: 1, WriteConcurrency: 1, PayloadBytes: 64}
	s := emptyStress(v)
	s.Write.Scheduled = 1
	s.Write.NotScheduled = 0
	s.Write.Dropped = 1
	run := Run{Settings: Settings{Scenario: "stress", Stress: &v}, Stress: s}
	if err := validateStressRecord(run); err == nil {
		t.Fatal("v2 accepted missing drop breakdown")
	}
	s.Protocol = stressProtocolV1
	if err := validateStressRecord(run); err != nil {
		t.Fatalf("v1 rejected: %v", err)
	}
}
