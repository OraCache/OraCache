package node_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/shardraft"
)

// Hold only the first encoder on an armed replica. The raft loop, real store
// capture, quorum reads and the remaining replicas operate normally. The
// embedded interface hides the node's image methods, so this machine keeps
// exercising the legacy worker path (a state machine with only
// CaptureCheckpoint); the image path has its own tests.
type pausedCheckpoint struct {
	shardraft.StateMachine
	sm                         *node.StateMachine
	armed                      atomic.Bool
	started, release, finished chan struct{}
	count                      atomic.Int32
}

func (m *pausedCheckpoint) CaptureCheckpoint() func(context.Context, io.Writer) error {
	m.count.Add(1)
	encode := m.sm.CaptureCheckpoint()
	if !m.armed.CompareAndSwap(true, false) {
		return encode
	}
	return func(ctx context.Context, w io.Writer) error {
		close(m.started)
		defer close(m.finished)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.release:
			return encode(ctx, w)
		}
	}
}

func TestCheckpointDuringRaftTraffic(t *testing.T) {
	for _, test := range []string{"catch-up", "leader-change", "stop"} {
		t.Run(test, func(t *testing.T) {
			var machines [3]*pausedCheckpoint
			c := newMemClusterWith(t, func(i int, sm *node.StateMachine) shardraft.StateMachine {
				m := &pausedCheckpoint{StateMachine: sm, sm: sm, started: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{})}
				machines[i] = m
				return m
			})
			l := c.leader(t)
			oldID := l.Status().PeerID
			m := machines[oldID-1]
			m.armed.Store(true)
			put := func(n *shardraft.Instance, rev int) {
				t.Helper()
				r, err := n.Put(context.Background(), &pb.PutRequest{Key: "k", Data: []byte(fmt.Sprint(rev))})
				if err != nil || r.Rev != uint64(rev) {
					t.Fatalf("put %d: %v %v", rev, r, err)
				}
			}
			for rev := 1; rev <= 4; rev++ {
				put(l, rev)
			}
			select {
			case <-m.started:
			case <-time.After(3 * time.Second):
				t.Fatal("encoder did not start")
			}
			if test == "stop" {
				l.Close()
				select {
				case <-m.finished:
				default:
					t.Fatal("Close returned before encoder stopped")
				}
				if l.Status().SnapshotIndex != 0 || l.Status().Running {
					t.Fatal(l.Status())
				}
				return
			}

			// Run linearizable reads concurrently with writes, while compaction
			// remains gated for more than a second interval of applied entries.
			readDone := make(chan error, 1)
			go func() {
				for range 16 {
					r, err := l.Get(context.Background(), &pb.GetRequest{Key: "k"})
					if err != nil {
						readDone <- err
						return
					}
					if r.Rev < 4 || string(r.Data) != fmt.Sprint(r.Rev) {
						readDone <- fmt.Errorf("torn read: %v", r)
						return
					}
				}
				readDone <- nil
			}()
			for rev := 5; rev <= 16; rev++ {
				put(l, rev)
			}
			if err := <-readDone; err != nil {
				t.Fatal(err)
			}
			if m.count.Load() != 1 || l.Status().SnapshotIndex != 0 {
				t.Fatal("overlapping checkpoint/early compaction", l.Status())
			}
			if test == "catch-up" {
				close(m.release)
				eventually(t, "coalesced snapshot at latest index", func() bool { return l.Status().SnapshotIndex == 20 })
				if m.count.Load() != 2 {
					t.Fatal("unexpected number of encoders", m.count.Load())
				}
				return
			}
			group := l.Status().GroupID
			cut := func(disconnect bool) {
				for _, n := range c.nodes {
					if peer := n.Status().PeerID; peer != oldID {
						c.network.Cut(group, oldID, peer, disconnect)
					}
				}
			}
			cut(true)
			var next *shardraft.Instance
			eventually(t, "majority elected a new leader", func() bool {
				for _, n := range c.nodes {
					if n != l && n.Status().Ready && n.Status().Role == "StateLeader" {
						next = n
						return true
					}
				}
				return false
			})
			for rev := 17; rev <= 40; rev++ {
				put(next, rev)
			}
			eventually(t, "new leader compacted beyond old log", func() bool { return next.Status().SnapshotIndex > l.Status().AppliedIndex })
			cut(false)
			eventually(t, "remote snapshot installed while old encoder is paused", func() bool {
				return l.Status().SnapshotIndex > 20 && l.Status().AppliedIndex == next.Status().AppliedIndex
			})
			remote := l.Status().SnapshotIndex
			close(m.release)
			<-m.finished
			for rev := 41; rev <= 52; rev++ {
				put(next, rev)
			}
			want, err := c.stores[next.Status().PeerID-1].Checkpoint()
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, "former leader accepted tail and newer local checkpoint", func() bool {
				got, _ := c.stores[oldID-1].Checkpoint()
				return l.Status().SnapshotIndex > remote && bytes.Equal(want, got)
			})
		})
	}
}
