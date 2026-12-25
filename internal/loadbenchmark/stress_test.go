package loadbenchmark

import (
	"context"
	"errors"
	"sync/atomic"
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
	for _, mutate := range []func(*StressSettings){func(v *StressSettings) { v.ReadRPS = 20001 }, func(v *StressSettings) { v.WriteRPS = 10001 }, func(v *StressSettings) { v.DurationSec = 31 }, func(v *StressSettings) { v.DurationSec = 0 }, func(v *StressSettings) { v.ReadRegions = []string{"a", "a"} }, func(v *StressSettings) { v.ReadRegions = nil }, func(v *StressSettings) { v.ReadConcurrency = 0 }, func(v *StressSettings) { v.PayloadBytes = 4097 }} {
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
	s.Protocol = stressProtocolV2
	if err := validateStressRecord(run); err == nil {
		t.Fatal("v2 accepted missing drop breakdown")
	}
	s.Protocol = stressProtocolV1
	if err := validateStressRecord(run); err != nil {
		t.Fatalf("v1 rejected: %v", err)
	}
}

func TestStressMaximumSettings(t *testing.T) {
	base := StressSettings{SaturateRead: true, SaturateWrite: true, AutoConcurrency: true, ReadRegions: []string{"region-a"}, DurationSec: 30, PayloadBytes: 128}
	normal, err := (Settings{Scenario: "stress", Stress: &base}).defaults()
	if err != nil {
		t.Fatal(err)
	}
	if v := normal.Stress; v.ReadConcurrency != stressReadConcurrency || v.WriteConcurrency != stressWriteConcurrency || v.planned() != 30000 || v.fixedPlanned() != 0 || v.progressUnit() != "milliseconds" {
		t.Fatalf("%+v", v)
	}
	fixed := StressSettings{ReadRPS: 20000, WriteRPS: 10000, DurationSec: 30, AutoConcurrency: true, ReadRegions: []string{"region-a"}, PayloadBytes: 64}
	if out, err := (Settings{Scenario: "stress", Stress: &fixed}).defaults(); err != nil || out.Stress.planned() != 900000 || out.Stress.progressUnit() != "requests" {
		t.Fatalf("fixed bound: %+v %v", out, err)
	}
	for _, mutate := range []func(*StressSettings){
		func(v *StressSettings) { v.ReadRPS = 1 }, func(v *StressSettings) { v.WriteRPS = 1 }, func(v *StressSettings) { v.ReadRegions = nil },
		func(v *StressSettings) { v.SaturateRead = false; v.SaturateWrite = false }, func(v *StressSettings) { v.ReadConcurrency = 0; v.AutoConcurrency = false },
	} {
		v := base
		mutate(&v)
		if _, err := (Settings{Scenario: "stress", Stress: &v}).defaults(); err == nil {
			t.Fatalf("accepted invalid maximum settings %+v", v)
		}
	}
	writeOnly := StressSettings{SaturateWrite: true, DurationSec: 1, WriteConcurrency: 2, PayloadBytes: 64}
	if out, err := (Settings{Scenario: "stress", Stress: &writeOnly}).defaults(); err != nil || out.Stress.readEnabled() || !out.Stress.writeEnabled() {
		t.Fatalf("write-only: %+v %v", out, err)
	}
	mixed := StressSettings{SaturateRead: true, ReadRegions: []string{"a"}, WriteRPS: 10000, DurationSec: 1, AutoConcurrency: true, PayloadBytes: 64}
	if out, err := (Settings{Scenario: "stress", Stress: &mixed}).defaults(); err != nil || out.Stress.fixedPlanned() != 10000 || out.Stress.planned() != 1000 {
		t.Fatalf("mixed: %+v %v", out, err)
	}
}

func TestStressMaximumNoBacklogAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		settings    StressSettings
		cancelEarly bool
	}{
		{"both_max", StressSettings{SaturateRead: true, SaturateWrite: true, DurationSec: 1, ReadConcurrency: 3, WriteConcurrency: 2, ReadRegions: []string{"a"}, PayloadBytes: 64}, false},
		{"read_max_write_fixed", StressSettings{SaturateRead: true, WriteRPS: 20, DurationSec: 1, ReadConcurrency: 3, WriteConcurrency: 2, ReadRegions: []string{"a"}, PayloadBytes: 64}, false},
		{"cancel_max", StressSettings{SaturateRead: true, SaturateWrite: true, DurationSec: 1, ReadConcurrency: 3, WriteConcurrency: 2, ReadRegions: []string{"a"}, PayloadBytes: 64}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelEarly {
				timer := time.AfterFunc(100*time.Millisecond, cancel)
				defer timer.Stop()
			}
			var readCalls, writeCalls, readInFlight, writeInFlight, peakRead, peakWrite atomic.Int64
			call := func(calls, inFlight, peak *atomic.Int64) stressRPC {
				return func(ctx context.Context, n int) stressOutcome {
					calls.Add(1)
					live := inFlight.Add(1)
					defer inFlight.Add(-1)
					for current := peak.Load(); live > current && !peak.CompareAndSwap(current, live); current = peak.Load() {
					}
					select {
					case <-ctx.Done():
						return stressOutcome{cancelled: true}
					case <-time.After(6 * time.Millisecond):
						return stressOutcome{latency: 6.25}
					}
				}
			}
			var result *StressSummary
			if err := runStress(ctx, tc.settings, *emptyStress(tc.settings), call(&readCalls, &readInFlight, &peakRead), call(&writeCalls, &writeInFlight, &peakWrite), func(s *StressSummary) { result = s }); errors.Is(err, context.Canceled) != tc.cancelEarly {
				t.Fatalf("unexpected cancellation: %v", err)
			}
			if result == nil || result.ProgressUnit != "milliseconds" || result.Protocol != stressProtocol {
				t.Fatalf("summary: %+v", result)
			}
			if result.Read.Started != int(readCalls.Load()) || result.Write.Started != int(writeCalls.Load()) || peakRead.Load() > 3 || peakWrite.Load() > 2 || result.Read.Started == 0 || result.Write.Started == 0 {
				t.Fatalf("actual calls/capacity mismatch: %+v peaks %d %d", result, peakRead.Load(), peakWrite.Load())
			}
			if result.Read.Mode != "saturation" || result.Read.LatencyMethod != stressHistogramLatency || result.Read.Scheduled != result.Read.Started || result.Read.Dropped != 0 || result.Read.NotScheduled != 0 || result.Read.TargetRPS != 0 {
				t.Fatalf("read maximum mismatch: %+v", result.Read)
			}
			if tc.settings.SaturateWrite {
				if result.Write.Mode != "saturation" || result.Write.Scheduled != result.Write.Started || result.Write.Dropped != 0 || result.Write.NotScheduled != 0 {
					t.Fatalf("write maximum mismatch: %+v", result.Write)
				}
			} else if result.Write.Mode != "fixed" || result.Write.LatencyMethod != stressExactLatency || result.Write.Scheduled != 20 {
				t.Fatalf("fixed stream mismatch: %+v", result.Write)
			}
			if result.ElapsedMS < result.OfferedMS || !tc.cancelEarly && result.OfferedMS != 1000 || tc.cancelEarly && (result.OfferedMS <= 0 || result.OfferedMS >= 1000) {
				t.Fatalf("timing: %+v", result)
			}
			if err := validateStressRecord(Run{Settings: Settings{Scenario: "stress", Stress: &tc.settings}, Stress: result}); err != nil {
				t.Fatal(err)
			}
			for _, pair := range []struct {
				stats StressOpStats
				read  bool
			}{{result.Read, true}, {result.Write, false}} {
				var aggregate StressWindowOp
				for _, window := range result.Windows {
					op := window.Write
					if pair.read {
						op = window.Read
					}
					aggregate.Started += op.Started
					aggregate.Success += op.Success
					aggregate.Errors += op.Errors
					aggregate.Cancelled += op.Cancelled
					aggregate.Dropped += op.Dropped
				}
				if aggregate.Started != pair.stats.Started || aggregate.Success != pair.stats.Success || aggregate.Errors != pair.stats.Errors || aggregate.Cancelled != pair.stats.Cancelled || aggregate.Dropped != pair.stats.Dropped {
					t.Fatalf("window conservation: %+v stats %+v", aggregate, pair.stats)
				}
			}
		})
	}
}

func TestStressMaximumHistogramBounded(t *testing.T) {
	c := &stressCollector{start: time.Now()}
	series := stressSeries{saturated: true}
	for i := 1; i <= 100000; i++ {
		c.complete(&series, stressOutcome{latency: float64(i%100+1) / 10})
	}
	if len(series.values) != 0 || len(series.windowValues[0]) != 0 || series.histogram.total != 100000 || series.stats.Success != 100000 {
		t.Fatal("maximum stream retained raw latency samples or lost observations")
	}
	p50, p95, p99 := series.histogram.quantiles()
	if p50 < 5 || p50 > 5.5 || p95 < 9.5 || p95 > 10 || p99 < 9.9 || p99 > 10 {
		t.Fatalf("histogram upper bound: %v %v %v", p50, p95, p99)
	}
	if series.histogram.maximum != 10 {
		t.Fatal("maximum not observed")
	}
}

func TestStressV2RecordsRemainCompatible(t *testing.T) {
	v := StressSettings{WriteRPS: 1, DurationSec: 1, WriteConcurrency: 1, PayloadBytes: 64}
	s := &StressSummary{Protocol: stressProtocolV2, Write: StressOpStats{TargetRPS: 1, Scheduled: 1, Started: 1, Success: 1}, Windows: []StressWindow{}}
	if err := validateStressRecord(Run{Settings: Settings{Scenario: "stress", Stress: &v}, Stress: s}); err != nil {
		t.Fatalf("legacy v2: %v", err)
	}
	v.SaturateWrite = true
	v.WriteRPS = 0
	if err := validateStressRecord(Run{Settings: Settings{Scenario: "stress", Stress: &v}, Stress: s}); err == nil {
		t.Fatal("legacy v2 accepted saturation")
	}
}

func TestStressMaximumNativeGateway(t *testing.T) {
	store := &fakeRegionalStore{data: map[string][]byte{}}
	address := fakeGatewayAddress(t, &fakeRegionalGW{region: "a", store: store, partitions: 1})
	s, err := New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	s.gateways = map[string][]regionalGateway{"a": {{Address: address}}}
	s.run.Topology = &Topology{Ready: true, RoutingMode: routingFixed, PartitionCount: 1, Regions: []RegionStatus{{ID: "a", Role: "master", Partitions: []PartitionStatus{{ID: 0, Replicas: []ReplicaStatus{{ID: "a-s0-n1"}}}}}}}
	v := StressSettings{SaturateRead: true, SaturateWrite: true, DurationSec: 1, ReadConcurrency: 1, WriteConcurrency: 1, ReadRegions: []string{"a"}, PayloadBytes: 64}
	s.run.Total = v.planned()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.stress(ctx, v, "test-max-native"); err != nil {
		t.Fatal(err)
	}
	run := s.current()
	summary := run.Stress
	if run.Completed != 1000 || run.Total != 1000 || summary.Read.Success == 0 || summary.Write.Success == 0 || summary.Read.Errors != 0 || summary.Write.Errors != 0 {
		t.Fatalf("progress=%d/%d summary=%+v", run.Completed, run.Total, summary)
	}
	if err := validateStressRecord(Run{Settings: Settings{Scenario: "stress", Stress: &v}, Stress: summary}); err != nil {
		t.Fatal(err)
	}
}
