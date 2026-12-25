package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/ttl"
)

func TestConfiguredReadBufferMetrics(t *testing.T) {
	for name, buckets := range map[string]bool{"fixed": false, "buckets": true} {
		t.Run(name, func(t *testing.T) {
			n, err := New(Config{
				NodeID: "a-1", Region: "a", GroupID: "a/0/1", PeerID: 1,
				Peers:    []Peer{{ID: 1, NodeID: "a-1", ClientAddr: "127.0.0.1:8001", RaftURL: "http://127.0.0.1:8002/raft"}},
				GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0", BucketRouting: buckets,
				TTLBufferCapacity: 1, MaxPending: 2,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(n.Close)
			if !n.reads.Record("a", 1) || !n.reads.Record("a", 2) || n.reads.Record("b", 1) {
				t.Fatal("expected one distinct key and one dropped observation")
			}
			if n.reads.RecordBatch([]ttl.ReadEvent{{Key: "a", ObservedRev: 3}, {Key: "b", ObservedRev: 1}}) {
				t.Fatal("full buffer accepted a batch containing a new key")
			}
			scrape := func(wantKeys string) {
				t.Helper()
				r := httptest.NewRecorder()
				n.httpSrv.Handler.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				if r.Code != http.StatusOK {
					t.Fatalf("scrape: %d %s", r.Code, r.Body)
				}
				body := r.Body.String()
				for _, want := range []string{"oracache_ttl_buffer_keys " + wantKeys, "oracache_ttl_buffer_dropped_total 1", "oracache_ttl_buffer_refused_batches_total 1"} {
					if !strings.Contains(body, "\n"+want+"\n") {
						t.Errorf("missing metric %q", want)
					}
				}
			}
			scrape("1")
			if got := n.reads.Drain(2); !reflect.DeepEqual(got, []ttl.ReadEvent{{Key: "a", ObservedRev: 2}}) {
				t.Fatalf("refused batch changed the buffer: %+v", got)
			}
			scrape("0")
		})
	}
}

func TestNodeRejectsNegativeLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*Config)
	}{
		{"ttl-buffer-capacity", func(c *Config) { c.TTLBufferCapacity = -1 }},
		{"raft-max-pending", func(c *Config) { c.MaxPending = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				NodeID: "a-1", Region: "a", GroupID: "a/0/1", PeerID: 1,
				Peers:    []Peer{{ID: 1, NodeID: "a-1", ClientAddr: "127.0.0.1:8001", RaftURL: "http://127.0.0.1:8002/raft"}},
				GRPCAddr: "127.0.0.1:0", RaftAddr: "127.0.0.1:0",
			}
			tc.set(&cfg)
			n, err := New(cfg)
			if err == nil {
				n.Close()
				t.Fatalf("accepted negative %s", tc.name)
			}
		})
	}
}

func TestDelayedReadReportPreservesRecreatedKeyTouch(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	put := func(deadline int64) uint64 {
		t.Helper()
		res, err := m.PutWithExpiration(&spb.PutWithExpirationRequest{
			Request:         &pb.PutRequest{Key: "key", Data: []byte("value")},
			ExpiresAtUnixMs: deadline,
		})
		if err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put: %v, %v", res, err)
		}
		return res.Rev
	}
	oldRev := put(10_000)
	deleted, err := m.Delete(ctx, &pb.DeleteRequest{Key: "key"})
	if err != nil || deleted.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		t.Fatalf("delete: %v, %v", deleted, err)
	}
	newRev := put(20_000)
	read, err := m.Get(ctx, &pb.GetRequest{Key: "key"})
	if err != nil || read.GetStatus() != pb.GetStatus_GET_STATUS_HIT || read.Rev != newRev {
		t.Fatalf("read recreated key: %v, %v", read, err)
	}
	// This is the buffer admission performed by the read report receiver.
	if !m.reads.RecordBatch([]ttl.ReadEvent{{Key: "key", ObservedRev: oldRev}}) {
		t.Fatal("buffer rejected delayed report")
	}
	touches := &spb.TouchBatchRequest{ExpiresAtUnixMs: 30_000}
	for _, event := range m.reads.Drain(ttl.MaxBatchSize) {
		touches.Touches = append(touches.Touches, &spb.KeyTouch{Key: event.Key, ObservedRev: event.ObservedRev})
	}
	if _, err := m.TouchBatch(touches); err != nil {
		t.Fatal(err)
	}
	expired, err := m.Expire(&spb.ExpireRequest{CutoffUnixMs: 20_000, Limit: 10})
	if err != nil || len(expired.GetExpiredKeys()) != 0 {
		t.Fatalf("delayed report prevented fresh TTL extension: %v, %v", expired, err)
	}
	read, err = m.Get(ctx, &pb.GetRequest{Key: "key"})
	if err != nil || read.GetStatus() != pb.GetStatus_GET_STATUS_HIT || read.Rev != newRev {
		t.Fatalf("recreated key did not survive: %v, %v", read, err)
	}
}

func TestStateMachineBuffersOnlySuccessfulReads(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)

	put, err := m.Put(ctx, &pb.PutRequest{
		Key:  "a",
		Data: []byte("value"),
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, req := range []*pb.GetRequest{
		{Key: "missing"},
		{Key: "a", Rev: put.Rev + 1},
		{Key: "a"},
	} {
		if _, err := m.Get(ctx, req); err != nil {
			t.Fatal(err)
		}
	}

	want := []ttl.ReadEvent{{Key: "a", ObservedRev: put.Rev}}
	if got := m.reads.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("buffered reads = %+v, want %+v", got, want)
	}
}

func TestGetReturnsHitWhenReadBufferIsFull(t *testing.T) {
	ctx := context.Background()
	m := replicationMachine(t, true, 10)
	m.reads = ttl.NewBuffer(1)

	var firstRev uint64
	for _, key := range []string{"a", "b"} {
		put, err := m.Put(ctx, &pb.PutRequest{
			Key: key, Data: []byte("value"),
		})
		if err != nil || put.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %q: %v, %v", key, put, err)
		}
		if key == "a" {
			firstRev = put.Rev
		}

		got, err := m.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_HIT {
			t.Fatalf("get %q: %v, %v", key, got, err)
		}
	}

	want := []ttl.ReadEvent{{Key: "a", ObservedRev: firstRev}}
	if got := m.reads.Drain(10); !reflect.DeepEqual(got, want) {
		t.Fatalf("full buffer replaced an existing observation: %+v", got)
	}
}
