package node_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// streamGate sits in the sender's HTTP client. For snapshot requests it lets
// the metadata-only message and the first bytes of the image through, then
// stalls the body. It records what really went over HTTP.
type streamGate struct {
	truncate         atomic.Bool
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
	commitCap   atomic.Uint64
	interrupted atomic.Bool
	isolated    atomic.Bool
	inst        *shardraft.Instance
	store       *store.Store
	srv         *httptest.Server
	run         func()
}

// A learner/follower that missed the log catches up over real localhost HTTP
// through a streamed image while GET and PUT on the leader keep completing, and
// then follows later commands.
func TestHTTPSnapshotStreamStalledWhileTrafficProceeds(t *testing.T) {
	for _, mode := range []string{"stalled-then-released", "stalled-until-timeout"} {
		t.Run(mode, func(t *testing.T) { runStreamTest(t, mode == "stalled-until-timeout", false) })
	}
}

func TestStreamRecoveryRetriesWithSameLeader(t *testing.T) {
	runStreamTest(t, true, true)
}

func runStreamTest(t *testing.T, timeout, stream bool) {
	g := &streamGate{stallFirst: timeout, release: make(chan struct{}), stalled: make(chan struct{})}
	t.Cleanup(func() {
		select {
		case <-g.release:
		default:
			close(g.release)
		}
	})
	sendTimeout := 400 * time.Millisecond // receive budget is at least 60x this timeout
	if timeout {
		sendTimeout = 50 * time.Millisecond // 3 s
	}

	members := streamMembers(t, g, sendTimeout, func(i int, c *shardraft.Config) {
		c.StreamRecovery = stream && i == 2
		if stream {
			c.SnapshotSendTimeout = time.Second
		}
	})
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
	for i := 0; i < 540; i++ {
		put(fmt.Sprintf("k%02d", i%30), 8<<10, byte('a'+i%26)) // some keys keep several versions
	}
	waitFor(t, "leader checkpoint", func() bool { return leader.inst.Status().SnapshotIndex > 500 })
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
func streamMembers(t *testing.T, g *streamGate, sendTimeout time.Duration, configure func(int, *shardraft.Config)) [3]*httpMember {
	t.Helper()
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
		cfg := shardraft.Config{
			RegionID: "r", ShardID: 0, GroupID: "r/s0/test", PeerID: uint64(i + 1), Peers: peers,
			TickInterval: 10 * time.Millisecond, ElectionTicks: 15, HeartbeatTicks: 1,
			RequestTimeout: 3 * time.Second, SendTimeout: sendTimeout, SnapshotEntries: 8,
			Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
		}
		configure(i, &cfg)
		m.inst, err = shardraft.NewInstance(cfg, sharding.NewMachine(m.store, &spb.Group{GroupId: "r/s0/test", Region: "r", MasterRegion: "r", ShardId: "0"}, 0, nil), transport)
		if err != nil {
			t.Fatal(err)
		}
		handler := m.inst.RaftHandler()
		m.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if m.isolated.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			// Simulate a follower that received entries but not the leader's
			// subsequent commit notification, without suppressing its ACKs.
			if cap := m.commitCap.Load(); cap != 0 && r.Header.Get("X-Oracache-Raft-Snapshot") == "" {
				data, err := io.ReadAll(r.Body)
				var msg raftpb.Message
				if err != nil || msg.Unmarshal(data) != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if msg.Type == raftpb.MsgApp || msg.Type == raftpb.MsgHeartbeat {
					msg.Commit = min(msg.Commit, cap)
					data, err = msg.Marshal()
					if err != nil {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
				}
				r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(data)), int64(len(data))
			}
			if r.Header.Get("X-Oracache-Raft-Snapshot") != "" && g.truncate.Load() {
				r.Body = io.NopCloser(io.LimitReader(r.Body, 4096))
				rr := httptest.NewRecorder()
				handler.ServeHTTP(rr, r)
				if strings.Contains(rr.Body.String(), "invalid snapshot image") {
					m.interrupted.Store(true)
				}
				w.WriteHeader(rr.Code)
				return
			}
			handler.ServeHTTP(w, r)
		})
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
	return members
}

func TestStreamRecoveryRequestsImageFromNewLeaderWithFullLog(t *testing.T) {
	runStreamFailover(t, false, false)
}

func TestStreamRecoveryKeepsArenaWhenSuccessorOnlyHasLog(t *testing.T) {
	runStreamFailover(t, true, false)
}

func TestStreamRecoveryRetriesWithoutSpareVoter(t *testing.T) {
	runStreamFailover(t, true, true)
}

func runStreamFailover(t *testing.T, lagCommit, stopSuccessor bool) {
	g := &streamGate{release: make(chan struct{}), stalled: make(chan struct{})}
	members := streamMembers(t, g, 300*time.Millisecond, func(i int, c *shardraft.Config) {
		c.StreamRecovery = true
		c.ReadMode = shardraft.Local
		c.SnapshotSendTimeout = 5 * time.Second
		c.RetainEntries = new(uint64)
		if i == 2 {
			// Receiving policy is local. The successor still stages its own imports in RAM.
			c.StreamRecovery = false
			c.SnapshotEntries = 10000
		}
	})
	released := false
	defer func() {
		if !released {
			close(g.release)
		}
	}()
	a, c, b := members[0], members[1], members[2]
	a.run()
	c.run()
	waitFor(t, "initial election", func() bool { return a.inst.Status().Role == "StateLeader" || c.inst.Status().Role == "StateLeader" })
	if c.inst.Status().Role == "StateLeader" {
		a, c = c, a
	}
	b.run()
	put := func(m *httpMember, key string, value string) uint64 {
		t.Helper()
		r, err := m.inst.Put(t.Context(), &pb.PutRequest{Key: key, Data: []byte(value)})
		if err != nil || r.GetRev() == 0 {
			t.Fatalf("put %s: %v %v", key, r, err)
		}
		return r.GetRev()
	}
	seed := put(a, "existing", "before")
	waitFor(t, "nonempty follower and successor", func() bool { return len(c.store.Versions("existing")) != 0 && len(b.store.Versions("existing")) != 0 })
	// Pin the original arena through a published checkpoint as well as the Store.
	for range 4 {
		put(a, "early", "pad")
	}
	// A checkpoint can precede the last padding write. Isolating c then would
	// cap b below a commit it may already have applied.
	baseline := a.inst.Status().AppliedIndex
	waitFor(t, "initial checkpoint and common applied index", func() bool {
		cs := c.inst.Status()
		return cs.SnapshotIndex >= 8 && cs.AppliedIndex == baseline && b.inst.Status().AppliedIndex == baseline
	})
	oldArena := weak.Make(&c.store.PeekBorrowed("existing", seed).Version.Data[0])
	c.isolated.Store(true)
	if lagCommit {
		b.commitCap.Store(c.inst.Status().LastIndex)
	}
	value := strings.Repeat("q", 8192)
	for i := range 16 {
		put(a, fmt.Sprint(i), value)
	}
	waitFor(t, "second peer has all writes without compacting", func() bool {
		bs, as := b.inst.Status(), a.inst.Status()
		return bs.LastIndex == as.AppliedIndex && (lagCommit || bs.AppliedIndex == as.AppliedIndex) && as.SnapshotIndex > c.inst.Status().LastIndex
	})
	if b.inst.Status().SnapshotIndex != 0 {
		t.Fatal("successor lost full history")
	}
	if stopSuccessor {
		b.inst.Close()
	}
	g.truncate.Store(lagCommit)
	c.isolated.Store(false)
	if lagCommit {
		close(g.release)
		released = true
		waitFor(t, "interrupted staged import", c.interrupted.Load)
		runtime.GC()
		bs, cs := b.inst.Status(), c.inst.Status()
		arenaAlive := oldArena.Value() != nil
		if bs.AppliedIndex > cs.LastIndex || cs.Recovering || !arenaAlive {
			t.Fatalf("expected the original arena and a successor with uncommitted entries: baseline=%d successorApplied=%d followerLast=%d recovering=%t arenaAlive=%t", baseline, bs.AppliedIndex, cs.LastIndex, cs.Recovering, arenaAlive)
		}
		if string(c.store.Peek("existing", seed).Version.Data) != "before" || len(c.store.Versions("15")) != 0 {
			t.Fatal("partial import changed the live store")
		}
		if stopSuccessor {
			g.truncate.Store(false)
			waitFor(t, "snapshot without successor", func() bool {
				return c.inst.Status().Ready && c.inst.Status().SnapshotIndex == a.inst.Status().SnapshotIndex &&
					reflect.DeepEqual(c.store.Versions("15"), a.store.Versions("15"))
			})
			tail := put(a, "tail", "after")
			waitFor(t, "tail after retry", func() bool { return string(c.store.Peek("tail", tail).Version.Data) == "after" })
			return
		}
		a.inst.Close()
		waitFor(t, "successor commits via intact voter", func() bool {
			return b.inst.Status().Role == "StateLeader" && c.inst.Status().Ready && len(c.store.Versions("15")) != 0
		})
		put(b, "tail", "after")
		waitFor(t, "tail after log replay", func() bool { return len(c.store.Versions("tail")) > 0 })
		return
	}
	select {
	case <-g.stalled:
	case <-time.After(5 * time.Second):
		t.Fatal("initial stream did not start")
	}
	for deadline := time.Now().Add(time.Second); len(c.store.Versions("existing")) != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("old arena still present during streamed import")
		}
	}
	checkBlocked := func() {
		t.Helper()
		s := c.inst.Status()
		if s.Ready || !s.Recovering || !s.Member || s.Role != "StateFollower" {
			t.Fatalf("unexpected recovering status: %+v", s)
		}
		if _, err := c.inst.Get(t.Context(), &pb.GetRequest{Key: "existing"}); err == nil {
			t.Fatal("served partial state")
		}
	}
	checkBlocked()
	runtime.GC()
	if oldArena.Value() != nil {
		t.Fatal("old arena pinned during import")
	}
	a.inst.Close()
	waitFor(t, "recovering voter elects successor", func() bool { return b.inst.Status().Role == "StateLeader" })
	for deadline := time.Now().Add(3 * time.Second); g.attempts.Load() < 2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("new leader ignored snapshot request with full log")
		}
	}
	checkBlocked()
	close(g.release)
	released = true
	waitFor(t, "snapshot and log applied", func() bool { return c.inst.Status().Ready && c.inst.Status().SnapshotIndex > 0 })
	tail := put(b, "tail", "after")
	waitFor(t, "tail committed", func() bool {
		return c.inst.Status().AppliedIndex == b.inst.Status().AppliedIndex && len(c.store.Versions("tail")) > 0
	})
	if got := c.store.Peek("existing", seed); string(got.Version.Data) != "before" || got.Version.Rev != seed {
		t.Fatal("lost seed")
	}
	if got := c.store.Peek("tail", tail); string(got.Version.Data) != "after" {
		t.Fatal("lost tail")
	}
	for i := range 16 {
		k := fmt.Sprint(i)
		if !reflect.DeepEqual(c.store.Versions(k), b.store.Versions(k)) || len(c.store.Versions(k)) == 0 {
			t.Fatalf("key %s differs", k)
		}
	}
	t.Logf("old=%d new=%d voter=%d snapshot=%d applied=%d", a.inst.Status().PeerID, b.inst.Status().PeerID, c.inst.Status().PeerID, c.inst.Status().SnapshotIndex, c.inst.Status().AppliedIndex)
}
