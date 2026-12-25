package shardraft

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cache"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type slowApplyCache struct {
	*cache.Server
	stall time.Duration
}

func (c slowApplyCache) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	time.Sleep(c.stall)
	return c.Server.Put(ctx, req)
}

func TestQueuedHeartbeatDoesNotRenewFollowerReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := Config{
			RegionID: "test", GroupID: "test", PeerID: 1, Peers: []Peer{{ID: 1}, {ID: 2}},
			TickInterval: 100 * time.Millisecond, ElectionTicks: 10,
		}
		stall := 2 * cfg.TickInterval * time.Duration(cfg.ElectionTicks)
		backend := slowApplyCache{Server: cache.New(), stall: stall}
		n, err := NewInstance(cfg, AdaptCache(backend), NewMemoryNetwork())
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- n.Run(t.Context()) }()
		defer func() {
			n.Close()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		step := func(m raftpb.Message) {
			t.Helper()
			m.From, m.To = 2, 1
			data, err := m.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			if err := n.Step(t.Context(), cfg.GroupID, data); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		before := n.HeartbeatStatus()
		index, term := before.CommitIndex+1, before.Term+1
		payload, err := proto.Marshal(&pb.PutRequest{Key: "key", Data: []byte("value")})
		if err != nil {
			t.Fatal(err)
		}
		step(raftpb.Message{Type: raftpb.MsgApp, Term: term, Index: before.CommitIndex, LogTerm: before.Term, Commit: index,
			Entries: []raftpb.Entry{{Term: term, Index: index, Data: encodeCommand(opPut, requestID{7: 2, 15: 1}, payload)}}})
		if s := n.Status(); s.CommitIndex != index || s.AppliedIndex != before.AppliedIndex {
			t.Fatalf("apply did not stall: %+v", s)
		}
		// Use a higher term to distinguish processing the queued heartbeat from dropping it.
		heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat, Term: term + 1, Commit: index, Index: index}
		step(heartbeat)
		time.Sleep(stall)
		synctest.Wait()
		s := n.HeartbeatStatus()
		if s.AppliedIndex != index || s.Term != heartbeat.Term || s.LeaderID != 2 {
			t.Fatalf("queued heartbeat or append was not processed: %+v", s)
		}
		if s.Ready || n.Status().Ready {
			t.Fatal("expired queued heartbeat renewed follower readiness")
		}
		step(heartbeat)
		if !n.HeartbeatStatus().Ready || !n.Status().Ready {
			t.Fatal("fresh heartbeat did not restore follower readiness")
		}
	})
}
