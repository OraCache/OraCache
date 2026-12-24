package loadbenchmark

import (
	"context"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"net"
	"sync"
	"testing"
	"time"
)

type fakeRegionalStore struct {
	mu   sync.Mutex
	data map[string][]byte
}
type fakeRegionalGW struct {
	pb.UnimplementedCacheGatewayServer
	region string
	store  *fakeRegionalStore
	wrong  bool
}

func (g *fakeRegionalGW) Put(_ context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	g.store.mu.Lock()
	defer g.store.mu.Unlock()
	g.store.data[r.Key] = r.Data
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1, ServedBy: &pb.ServedBy{Region: g.region}}, nil
}
func (g *fakeRegionalGW) Get(_ context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	g.store.mu.Lock()
	defer g.store.mu.Unlock()
	v := g.store.data[r.Key]
	if !r.GetHints().GetLocalOnly() || r.GetHints().GetPreferRegion() != g.region {
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
	}
	if g.wrong {
		v = []byte("bad")
	}
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, Data: v, ServedBy: &pb.ServedBy{Region: g.region}}, nil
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
