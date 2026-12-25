package node

import (
	"bytes"
	"context"
	"maps"
	"net"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/internal/cpagent"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpconfig/cpconfigtest"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type retryBucketReceiver struct {
	*bucketReceiver
	calls atomic.Int32
}

func (s *retryBucketReceiver) Replicate(ctx context.Context, req *rpb.ReplicateRequest) (*rpb.ReplicateResponse, error) {
	switch s.calls.Add(1) {
	case 1:
		return nil, status.Error(codes.Unavailable, "retry")
	case 2:
		return &rpb.ReplicateResponse{}, nil // short ACK
	default:
		return s.bucketReceiver.Replicate(ctx, req)
	}
}

func TestBucketWANMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	newNode := func(region string, rc replication.Config) *Node {
		t.Helper()
		id := region + "-1"
		n, err := New(Config{NodeID: id, Region: region, GroupID: region + "0", PeerID: 1,
			Peers:    []Peer{{ID: 1, NodeID: id, ClientAddr: "unused", RaftURL: "http://127.0.0.1/raft"}},
			GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0", TickInterval: 10 * time.Millisecond, ElectionTicks: 5,
			CPAddr: "127.0.0.1:1", BucketRouting: true, ReplicationParallelism: 2, BucketOutboxBytesLimit: 1 << 20,
			Store: store.Config{MaxBytes: 4 << 20, MaxValueBytes: 2 << 20}, Replication: rc})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { n.inst.Run(ctx); close(done) }()
		t.Cleanup(func() { cancel(); <-done; n.Close() })
		waitForCacheRouting(t, ctx, id+" leader", func() bool { return n.Status().Ready })
		return n
	}
	dst := newNode("us", replication.Config{SourceRegion: "eu", SourceGroupID: "eu0"})
	n := newNode("eu", replication.Config{TargetRegions: []string{"us"}, OutboxLimit: 2})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	rpb.RegisterReplicationServiceServer(server, &retryBucketReceiver{bucketReceiver: &bucketReceiver{Node: dst}})
	go server.Serve(lis)
	defer server.Stop()
	cfg := cpconfigtest.ConfigWithCount(1, 1)
	cfg.Nodes[2].Address = lis.Addr().String()
	cfg.Partitions[1].ReplicaNodeIDs = []string{"us-1"}
	holder := cpconfig.NewHolder()
	if err := holder.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	n.agent, err = cpagent.New(cpagent.Options{NodeID: "eu-1", Region: "eu", Client: noControlPlaneIO{}, Statuses: n, Holder: holder})
	if err != nil {
		t.Fatal(err)
	}
	put := func(key string, data []byte, want codes.Code) uint64 {
		t.Helper()
		resp, err := n.inst.Put(ctx, &pb.PutRequest{Key: key, Data: data})
		if status.Code(err) != want || (err == nil && resp.GetStatus() != pb.PutStatus_PUT_STATUS_OK) {
			t.Fatal(resp, err)
		}
		return resp.GetRev()
	}
	large, small := bytes.Repeat([]byte("x"), 600<<10), []byte("y")
	revLarge := put("1187", large, codes.OK)
	put("1187", large, codes.ResourceExhausted)               // bytes only
	put("1329", make([]byte, 1<<20), codes.ResourceExhausted) // permanently oversized, not a retryable refusal
	revSmall := put("1329", small, codes.OK)
	put("1329", small, codes.ResourceExhausted) // event count only
	put("1187", large, codes.ResourceExhausted) // both
	_, _, ack, err := (&bucketSource{Node: n}).Next(ctx, [partition.DefaultCount]byte{})
	if err != nil || ack == nil {
		t.Fatal("missing batch", err)
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	if ack(stopped) == nil {
		t.Fatal("cancelled ACK succeeded")
	}
	done := make(chan struct{})
	go func() { n.senders[0].Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	waitForCacheRouting(t, ctx, "both ACKs", func() bool { return n.bucketPending.Load() == 0 })
	for _, v := range []struct {
		key  string
		data []byte
		rev  uint64
	}{{"1187", large, revLarge}, {"1329", small, revSmall}} {
		got, err := dst.inst.Get(ctx, &pb.GetRequest{Key: v.key})
		if err != nil || got.GetRev() != v.rev || !bytes.Equal(got.GetData(), v.data) {
			t.Fatalf("destination %q: revision=%d, bytes=%d, err=%v", v.key, got.GetRev(), len(got.GetData()), err)
		}
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	var got map[string]uint64
	waitForCacheRouting(t, ctx, "both ACK measurements", func() bool {
		w := httptest.NewRecorder()
		n.httpSrv.Handler.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		families, err := parser.TextToMetricFamilies(w.Body)
		if err != nil {
			t.Fatal(err)
		}
		got = map[string]uint64{}
		for _, name := range []string{"oracache_replication_outbox_rejections_total", "oracache_replication_bucket_duration_seconds"} {
			for _, m := range families[name].GetMetric() {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				if labels["target_region"] != "us" {
					t.Fatalf("unexpected metric labels: %v", labels)
				}
				if m.Counter != nil {
					got[labels["reason"]] = uint64(m.Counter.GetValue())
				} else {
					h := m.GetHistogram()
					if h.GetSampleCount() > 0 && h.GetSampleSum() <= 0 {
						t.Fatalf("empty histogram %v", labels)
					}
					got[labels["stage"]+"/"+labels["outcome"]] = h.GetSampleCount()
				}
			}
		}
		return got["ack/ok"] >= 2
	})
	want := map[string]uint64{"events": 1, "bucket_bytes": 1, "both": 1, "delivery/error": 2, "delivery/ok": 2, "ack/error": 1, "ack/ok": 2}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
