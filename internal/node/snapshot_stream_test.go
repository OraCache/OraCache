package node_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// streamGate sits in the sender's HTTP client. For snapshot requests it lets
// the metadata-only message and the first bytes of the image through, then
// stalls the body. It records what really went over HTTP.
type streamGate struct {
	stallFirst       bool          // a first attempt stalls until its context ends
	release          chan struct{} // releases stalled bodies
	stalled          chan struct{} // closed when the first body stalls
	once             sync.Once
	attempts         atomic.Int32
	length           atomic.Int64
	placeholderBytes atomic.Int64 // Snapshot.Data of the MsgSnap on the wire
}

type gatedBody struct {
	io.ReadCloser
	g       *streamGate
	ctx     context.Context
	stall   bool
	seen    []byte
	read    int
	decoded bool
}

func (b *gatedBody) Read(p []byte) (int, error) {
	if b.read >= 4096 && b.stall {
		b.g.once.Do(func() { close(b.g.stalled) })
		select {
		case <-b.g.release:
		case <-b.ctx.Done():
			return 0, b.ctx.Err()
		}
	}
	n, err := b.ReadCloser.Read(p)
	if !b.decoded && b.read < 1<<16 {
		b.seen = append(b.seen, p[:n]...)
		if len(b.seen) >= 4 && len(b.seen) >= 4+int(binary.BigEndian.Uint32(b.seen)) {
			var m raftpb.Message
			if m.Unmarshal(b.seen[4:4+binary.BigEndian.Uint32(b.seen)]) == nil && m.Type == raftpb.MsgSnap {
				b.g.placeholderBytes.Store(int64(len(m.Snapshot.Data)))
			}
			b.decoded = true
		}
	}
	b.read += n
	return n, err
}

type gatingRoundTripper struct {
	base http.RoundTripper
	g    *streamGate
}

func (t gatingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("X-Oracache-Raft-Snapshot") == "" {
		return t.base.RoundTrip(req)
	}
	attempt := t.g.attempts.Add(1)
	t.g.length.Store(req.ContentLength)
	// Without stallFirst every attempt stalls until released; with it only the
	// first one stalls and it is never released, so the transfer must time out.
	stall := !t.g.stallFirst || attempt == 1
	req = req.Clone(req.Context())
	req.Body = &gatedBody{ReadCloser: req.Body, g: t.g, ctx: req.Context(), stall: stall}
	return t.base.RoundTrip(req)
}

type httpMember struct {
	inst  *shardraft.Instance
	store *store.Store
	srv   *httptest.Server
	run   func()
}

// A learner/follower that missed the log catches up over real localhost HTTP
// through a streamed image while GET and PUT on the leader keep completing, and
// then follows later commands.
func TestHTTPSnapshotStreamStalledWhileTrafficProceeds(t *testing.T) {
	for _, mode := range []string{"stalled-then-released", "stalled-until-timeout"} {
		t.Run(mode, func(t *testing.T) { runStreamTest(t, mode == "stalled-until-timeout") })
	}
}

func runStreamTest(t *testing.T, timeout bool) {
	g := &streamGate{stallFirst: timeout, release: make(chan struct{}), stalled: make(chan struct{})}
	t.Cleanup(func() {
		select {
		case <-g.release:
		default:
			close(g.release)
		}
	})
	sendTimeout := 400 * time.Millisecond // snapshot transfers get 60x
	if timeout {
		sendTimeout = 50 * time.Millisecond // 3 s
	}

	var members [3]*httpMember
	peers := make([]shardraft.Peer, 3)
	for i := range members {
		srv := httptest.NewUnstartedServer(nil)
		members[i] = &httpMember{srv: srv}
		peers[i] = shardraft.Peer{ID: uint64(i + 1), NodeID: fmt.Sprintf("n%d", i+1), Address: fmt.Sprintf("n%d:50051", i+1), RaftAddress: "http://" + srv.Listener.Addr().String()}
	}
	addrs := map[uint64]string{}
	for _, p := range peers {
		addrs[p.ID] = p.RaftAddress
	}
	for i, m := range members {
		var err error
		if m.store, err = store.New(store.Config{MaxVersions: 3, MaxBytes: 64 << 20, MaxValueBytes: 16 << 10}); err != nil {
			t.Fatal(err)
		}
		client := &http.Client{Transport: gatingRoundTripper{http.DefaultTransport, g}, Timeout: 2 * time.Second}
		transport, err := shardraft.NewHTTPTransport(addrs, client)
		if err != nil {
			t.Fatal(err)
		}
		m.inst, err = shardraft.NewInstance(shardraft.Config{
			RegionID: "r", ShardID: 1, GroupID: "stream/1", PeerID: uint64(i + 1), Peers: peers,
			TickInterval: 10 * time.Millisecond, ElectionTicks: 15, HeartbeatTicks: 1,
			RequestTimeout: 3 * time.Second, SendTimeout: sendTimeout, SnapshotEntries: 8,
			Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
		}, node.NewStateMachine(m.store, &replication.State{}), transport)
		if err != nil {
			t.Fatal(err)
		}
		m.srv.Config.Handler = m.inst.RaftHandler()
		m.srv.Start()
		finished := make(chan error, 1)
		m.run = func() { go func() { finished <- m.inst.Run(context.Background()) }() }
		t.Cleanup(func() {
			m.inst.Close()
			select {
			case err := <-finished:
				if err != nil {
					t.Errorf("Run: %v", err)
				}
			case <-time.After(5 * time.Second):
			}
			m.srv.Close()
		})
	}
	// Peer 3 is down while the others write and compact; 2 of 3 is a quorum.
	members[0].run()
	members[1].run()

	var leader *httpMember
	waitFor(t, "leader", func() bool {
		for _, m := range members[:2] {
			if s := m.inst.Status(); s.Running && s.Ready && s.Role == "StateLeader" {
				leader = m
				return true
			}
		}
		return false
	})
	ctx := context.Background()
	put := func(key string, size int, fill byte) {
		t.Helper()
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		r, err := leader.inst.Put(pctx, &pb.PutRequest{Key: key, Data: []byte(strings.Repeat(string(fill), size))})
		if err != nil || r.Status != pb.PutStatus_PUT_STATUS_OK {
			t.Fatalf("put %s: %v %v", key, r, err)
		}
	}
	for i := 0; i < 40; i++ {
		put(fmt.Sprintf("k%02d", i%30), 8<<10, byte('a'+i%26)) // some keys keep several versions
	}
	waitFor(t, "leader checkpoint", func() bool { return leader.inst.Status().SnapshotIndex > 0 })
	n := leader.inst.Status().SnapshotIndex

	members[2].run()
	select {
	case <-g.stalled:
	case <-time.After(10 * time.Second):
		t.Fatal("no snapshot stream started")
	}
	if s := members[2].inst.Status(); s.SnapshotIndex != 0 {
		t.Fatalf("peer 3 installed a snapshot that is still stalled: %+v", s)
	}

	// GET and PUT proceed while the stream is stalled, none of them near the stall.
	stalledAt := time.Now()
	for i := 0; i < 25; i++ {
		start := time.Now()
		put(fmt.Sprintf("later%02d", i), 2<<10, 'z')
		gctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		got, err := leader.inst.Get(gctx, &pb.GetRequest{Key: "k05"})
		cancel()
		if err != nil || got.Status != pb.GetStatus_GET_STATUS_HIT {
			t.Fatalf("get while stalled: %v %v", got, err)
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("operation %d took %v while the stream was stalled", i, d)
		}
	}
	if !timeout && time.Since(stalledAt) > 1500*time.Millisecond {
		t.Fatalf("traffic took %v: it was held by the stalled stream", time.Since(stalledAt))
	}
	if s := members[2].inst.Status(); !timeout && s.SnapshotIndex != 0 {
		t.Fatalf("peer 3 installed before release: %+v", s)
	}
	if !timeout {
		close(g.release)
	}

	put("after-catch-up", 100, 'q')
	last := leader.inst.Status().AppliedIndex
	waitFor(t, "peer 3 catches up", func() bool {
		s := members[2].inst.Status()
		return s.AppliedIndex >= last && s.SnapshotIndex >= n
	})
	if timeout {
		select {
		case <-g.release:
		default:
		}
		if g.attempts.Load() < 2 {
			t.Fatalf("a timed-out transfer was not retried: %d attempts", g.attempts.Load())
		}
	}

	// Equal state at and after N: every key, all retained versions, same revisions.
	var keys []string
	for i := 0; i < 30; i++ {
		keys = append(keys, fmt.Sprintf("k%02d", i))
	}
	for i := 0; i < 25; i++ {
		keys = append(keys, fmt.Sprintf("later%02d", i))
	}
	keys = append(keys, "after-catch-up")
	for _, k := range keys {
		want, got := leader.store.Versions(k), members[2].store.Versions(k)
		if len(want) == 0 || !reflect.DeepEqual(want, got) {
			t.Fatalf("key %s differs on the caught-up peer:\n leader %v\n peer 3 %v", k, len(want), len(got))
		}
	}
	if a, b := leader.store.Stats(), members[2].store.Stats(); a != b {
		t.Fatalf("stats differ: %+v %+v", a, b)
	}

	// What went over HTTP: a small metadata-only MsgSnap and a streamed image.
	if g.length.Load() < 200<<10 {
		t.Fatalf("snapshot request carried %d bytes, expected the streamed image", g.length.Load())
	}
	if pb := g.placeholderBytes.Load(); pb == 0 || pb > 4<<10 {
		t.Fatalf("MsgSnap carried %d bytes of Snapshot.Data, want a small placeholder", pb)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: %s", what)
		}
	}
}
