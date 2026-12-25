package shardraft

import (
	"testing"
	"time"

	"github.com/OraCache/oracache/internal/cache"
	"go.etcd.io/raft/v3/raftpb"
)

type queueObserver struct{ drops, bytes, sendErrors int }

func (*queueObserver) ObserveDuration(TimingStage, time.Duration) {}
func (o *queueObserver) RecordSendError()                         { o.sendErrors++ }
func (o *queueObserver) RecordQueueDrop(size int)                 { o.drops++; o.bytes += size }

func TestSlowPeerLeavesRoomForHeartbeat(t *testing.T) {
	// Drive both voters synchronously so a stopped sender cannot race the assertions.
	newPeer := func(id uint64) *Instance {
		cfg := Config{BoundedReplication: true, RegionID: "r", GroupID: "g", PeerID: id, Peers: []Peer{{ID: 1}, {ID: 2}}, Observer: &queueObserver{}}
		n, err := NewInstance(cfg, AdaptCache(cache.New()), NewMemoryNetwork())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { n.Close() })
		if err := n.processReady(); err != nil {
			t.Fatal(err)
		}
		return n
	}
	a, b := newPeer(1), newPeer(2)
	if err := a.raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 12; round++ {
		if err := a.processReady(); err != nil {
			t.Fatal(err)
		}
		q := a.outbound[b.cfg.PeerID]
		if len(q) == 0 {
			break
		}
		for len(q) > 0 {
			var m raftpb.Message
			if err := m.Unmarshal((<-q).data); err != nil {
				t.Fatal(err)
			}
			if err := b.raw.Step(m); err != nil {
				t.Fatal(err)
			}
		}
		a, b = b, a
	}
	if a.cfg.PeerID != 1 {
		a, b = b, a
	}
	if a.raw.BasicStatus().Lead != 1 || a.raw.BasicStatus().Commit <= 2 {
		t.Fatal("election did not commit")
	}
	q := a.outbound[2]
	for range cap(q) + 1 {
		if err := a.raw.Propose([]byte("pending")); err != nil {
			t.Fatal(err)
		}
		if err := a.processReady(); err != nil {
			t.Fatal(err)
		}
	}
	obs := a.cfg.Observer.(*queueObserver)
	if len(q) != 4 || obs.drops != 0 {
		t.Fatalf("blocked peer: %d/%d queued, %d dropped", len(q), cap(q), obs.drops)
	}
	a.raw.Tick()
	if err := a.processReady(); err != nil {
		t.Fatal(err)
	}
	var last outgoing
	for len(q) > 0 {
		last = <-q
	}
	var m raftpb.Message
	if err := m.Unmarshal(last.data); err != nil || m.Type != raftpb.MsgHeartbeat {
		t.Fatalf("heartbeat missing: %v, %v", m.Type, err)
	}
	// Fill the queue with no sender. The very next tick drops one heartbeat locally.
	for len(q) < cap(q) {
		q <- outgoing{}
	}
	a.raw.Tick()
	if err := a.processReady(); err != nil {
		t.Fatal(err)
	}
	if obs.drops != 1 || obs.bytes != len(last.data) || obs.sendErrors != 0 {
		t.Fatalf("queue counters: %+v, want one local drop of %d bytes", obs, len(last.data))
	}
}
