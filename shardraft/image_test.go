package shardraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/OraCache/oracache/internal/cache"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeMachine accepts images that start with "GOOD" and records installs.
type fakeMachine struct {
	StateMachine
	mu       sync.Mutex
	block    chan struct{} // ReadImage waits for it, or for ctx
	reading  chan struct{} // receives when a blocked ReadImage started
	restored [][]byte
}

type fakeImage struct{ data []byte }

func (i fakeImage) Size() (int64, error) { return int64(len(i.data)), nil }
func (i fakeImage) WriteImage(_ context.Context, w io.Writer) error {
	_, err := w.Write(i.data)
	return err
}

func (m *fakeMachine) CaptureImage() SnapshotImage { return fakeImage{[]byte("GOOD-local")} }

func (m *fakeMachine) ReadImage(ctx context.Context, r io.Reader, size int64) (SnapshotImage, error) {
	m.mu.Lock()
	block := m.block
	m.mu.Unlock()
	if block != nil {
		m.reading <- struct{}{}
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	if !bytes.HasPrefix(data, []byte("GOOD")) {
		return nil, errors.New("bad image")
	}
	return fakeImage{data}, nil
}

func (m *fakeMachine) RestoreImage(img SnapshotImage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restored = append(m.restored, img.(fakeImage).data)
	return nil
}

func (m *fakeMachine) installs() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.restored)
}

const testImageID = "00112233445566778899aabbccddeeff"

type receiver struct {
	n       *Instance
	m       *fakeMachine
	cfg     Config
	stopped bool
	done    chan error
}

func newReceiver(t *testing.T, mutate func(*Config)) *receiver {
	t.Helper()
	cfg := Config{
		RegionID: "r", ShardID: 1, GroupID: "g", PeerID: 3,
		Peers:        []Peer{{ID: 1, NodeID: "a"}, {ID: 2, NodeID: "b"}, {ID: 3, NodeID: "c"}},
		TickInterval: 10 * time.Millisecond, ElectionTicks: 15, HeartbeatTicks: 1,
		SendTimeout: 10 * time.Millisecond, SnapshotEntries: 1000,
		Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	m := &fakeMachine{StateMachine: AdaptCache(cache.New()), reading: make(chan struct{}, 4)}
	n, err := NewInstance(cfg, m, NewMemoryNetwork())
	if err != nil {
		t.Fatal(err)
	}
	r := &receiver{n: n, m: m, cfg: cfg, done: make(chan error, 1)}
	go func() { r.done <- n.Run(context.Background()) }()
	t.Cleanup(func() { r.stop(t) })
	for deadline := time.Now().Add(3 * time.Second); !n.Status().Running; {
		if time.Now().After(deadline) {
			t.Fatal("instance did not start")
		}
		time.Sleep(time.Millisecond)
	}
	return r
}

// stop joins the owner so its private fields can be inspected.
func (r *receiver) stop(t *testing.T) {
	t.Helper()
	if r.stopped {
		return
	}
	r.stopped = true
	r.n.Close()
	if err := <-r.done; err != nil {
		t.Errorf("Run: %v", err)
	}
}

func placeholder(t *testing.T, id string, index, term uint64) raftpb.Message {
	t.Helper()
	meta := snapshotMetadata{Version: 1, Index: 1, Peers: map[uint64]Peer{1: {ID: 1, NodeID: "a"}, 2: {ID: 2, NodeID: "b"}, 3: {ID: 3, NodeID: "c"}},
		Removed: map[uint64]bool{}, Operations: map[string]membershipRecord{}, Image: &imageRef{ID: id}}
	data, err := frameSnapshotMeta(meta, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	return raftpb.Message{Type: raftpb.MsgSnap, From: 1, To: 3, Term: 2, Snapshot: &raftpb.Snapshot{
		Data: data, Metadata: raftpb.SnapshotMetadata{Index: index, Term: term, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}}
}

func frame(t *testing.T, m raftpb.Message, image string) (io.Reader, int64) {
	t.Helper()
	data, err := m.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	binary.Write(&b, binary.BigEndian, uint32(len(data)))
	b.Write(data)
	b.WriteString(image)
	return &b, int64(b.Len())
}

func code(err error) codes.Code { return status.Code(err) }

func TestReceiveSnapshotRejectsBrokenTransfersWithoutInstall(t *testing.T) {
	r := newReceiver(t, nil)
	before := r.n.Status()
	good := placeholder(t, testImageID, 10, 2)
	inline := good
	inline.Snapshot = &raftpb.Snapshot{Data: []byte("inline"), Metadata: good.Snapshot.Metadata}
	wrongType := good
	wrongType.Type = raftpb.MsgApp
	unknown := good
	unknown.From = 9
	toOther := good
	toOther.To = 2
	badID := placeholder(t, "not-hex", 10, 2)
	noIndex := placeholder(t, testImageID, 0, 2)

	ctx := context.Background()
	cases := []struct {
		name string
		run  func() error
	}{
		{"wrong group", func() error { b, n := frame(t, good, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "other", b, n) }},
		{"length below prefix", func() error { return r.n.ReceiveSnapshot(ctx, "g", bytes.NewReader(nil), 3) }},
		{"length above limit", func() error {
			b, _ := frame(t, good, "GOOD-image")
			return r.n.ReceiveSnapshot(ctx, "g", b, r.cfg.MaxWireBytes+1<<20)
		}},
		{"truncated image", func() error { b, n := frame(t, good, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n+5) }},
		{"truncated message", func() error {
			return r.n.ReceiveSnapshot(ctx, "g", bytes.NewReader([]byte{0, 0, 0, 200, 1, 2}), 6)
		}},
		{"zero message length", func() error { return r.n.ReceiveSnapshot(ctx, "g", bytes.NewReader(make([]byte, 20)), 20) }},
		{"no image", func() error { b, n := frame(t, good, ""); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
		{"not a snapshot", func() error { b, n := frame(t, wrongType, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
		{"unknown sender", func() error { b, n := frame(t, unknown, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
		{"other target", func() error { b, n := frame(t, toOther, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
		{"inline data is not a placeholder", func() error { b, n := frame(t, inline, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
		{"bad placeholder id", func() error { b, n := frame(t, badID, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
		{"placeholder without index", func() error { b, n := frame(t, noIndex, "GOOD-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
		{"corrupt image", func() error { b, n := frame(t, good, "BAD!-image"); return r.n.ReceiveSnapshot(ctx, "g", b, n) }},
	}
	for _, c := range cases {
		if err := c.run(); code(err) != codes.InvalidArgument {
			t.Errorf("%s: got %v, want InvalidArgument", c.name, err)
		}
	}
	// A placeholder must never arrive as an ordinary message either.
	data, _ := good.Marshal()
	if err := r.n.Step(ctx, "g", data); code(err) != codes.InvalidArgument {
		t.Errorf("Step accepted a placeholder: %v", err)
	}
	// Streams on a machine without images are refused, not turned into empty state.
	plain := &Instance{cache: AdaptCache(cache.New()), cfg: r.cfg}
	if err := plain.ReceiveSnapshot(ctx, "g", bytes.NewReader(nil), 100); code(err) != codes.Unimplemented {
		t.Errorf("plain machine: %v", err)
	}

	r.stop(t)
	// Bootstrap applied the three configuration entries; nothing else moved.
	if st := r.n.Status(); st.SnapshotIndex != 0 || st.AppliedIndex != before.AppliedIndex || st.Term > 1 || r.m.installs() != 0 || r.n.staged != nil || r.n.image != nil {
		t.Fatalf("a rejected transfer changed the instance: %+v installs=%d", st, r.m.installs())
	}
}

func TestAcceptedSnapshotInstallsOnceAndStaleOneIsReleased(t *testing.T) {
	r := newReceiver(t, nil)
	ctx := context.Background()
	b, n := frame(t, placeholder(t, testImageID, 10, 2), "GOOD-remote")
	if err := r.n.ReceiveSnapshot(ctx, "g", b, n); err != nil {
		t.Fatal(err)
	}
	eventually(t, "snapshot install", func() bool { return r.n.Status().SnapshotIndex == 10 })
	// Raft ignores a snapshot at or below the applied index: the transport call
	// succeeds, nothing is installed and the image is released.
	b, n = frame(t, placeholder(t, "ffeeddccbbaa99887766554433221100", 7, 2), "GOOD-stale")
	if err := r.n.ReceiveSnapshot(ctx, "g", b, n); err != nil {
		t.Fatal(err)
	}
	r.stop(t)

	st := r.n.Status()
	if st.SnapshotIndex != 10 || st.AppliedIndex != 10 || len(r.m.restored) != 1 || string(r.m.restored[0]) != "GOOD-remote" {
		t.Fatalf("status %+v, installs %q", st, r.m.restored)
	}
	if r.n.staged != nil {
		t.Fatal("a stale image is still held")
	}
	// Storage serves this replica's own image, bound to the installed position.
	snap, err := r.n.storage.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	id, ok := snapshotImageID(snap.Data)
	p := r.n.image
	if !ok || p == nil || p.id != id || id == testImageID || p.index != 10 || p.term != 2 || !slices.Equal(p.conf.Voters, []uint64{1, 2, 3}) {
		t.Fatalf("local image %+v, storage placeholder %q", p, id)
	}
	if size, _ := p.image.Size(); size != int64(len("GOOD-local")) {
		t.Fatal("installed state was not captured for later transfers")
	}
}

func TestReceiveSnapshotBoundsConcurrencyAndTime(t *testing.T) {
	r := newReceiver(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	r.m.mu.Lock()
	r.m.block = release
	r.m.mu.Unlock()
	first := make(chan error, 1)
	b, n := frame(t, placeholder(t, testImageID, 10, 2), "GOOD-image")
	go func() { first <- r.n.ReceiveSnapshot(ctx, "g", b, n) }()
	<-r.m.reading

	b2, n2 := frame(t, placeholder(t, testImageID, 10, 2), "GOOD-image")
	if err := r.n.ReceiveSnapshot(context.Background(), "g", b2, n2); code(err) != codes.ResourceExhausted {
		t.Fatalf("second concurrent transfer: %v", err)
	}
	cancel()
	if err := <-first; code(err) != codes.Canceled {
		t.Fatalf("cancelled transfer: %v", err)
	}

	// A stalled read is cut by the bounded timeout (60 x SendTimeout), not left holding the slot.
	start := time.Now()
	b, n = frame(t, placeholder(t, testImageID, 10, 2), "GOOD-image")
	if err := r.n.ReceiveSnapshot(context.Background(), "g", b, n); code(err) != codes.DeadlineExceeded {
		t.Fatalf("stalled transfer: %v", err)
	}
	if d := time.Since(start); d < 500*time.Millisecond || d > 3*time.Second {
		t.Fatalf("timeout after %v", d)
	}
	if r.m.installs() != 0 || r.n.Status().SnapshotIndex != 0 {
		t.Fatal("an aborted transfer changed the instance")
	}

	// The slot is free again and the next transfer installs.
	r.m.mu.Lock()
	r.m.block = nil
	r.m.mu.Unlock()
	b, n = frame(t, placeholder(t, testImageID, 10, 2), "GOOD-image")
	if err := r.n.ReceiveSnapshot(context.Background(), "g", b, n); err != nil {
		t.Fatal(err)
	}
	eventually(t, "install after aborted transfers", func() bool { return r.n.Status().SnapshotIndex == 10 })
}

type plainTransport struct{ sent [][]byte }

func (p *plainTransport) Send(_ context.Context, _ string, _ uint64, data []byte) error {
	p.sent = append(p.sent, data)
	return nil
}

type streamTransport struct {
	plainTransport
	message []byte
	image   SnapshotImage
}

func (s *streamTransport) SendSnapshot(_ context.Context, _ string, _ uint64, message []byte, image SnapshotImage) error {
	s.message, s.image = message, image
	return nil
}

func TestSnapshotDeliveryStreamsOrFallsBackToSelfContainedMessage(t *testing.T) {
	msg := placeholder(t, testImageID, 10, 2)
	data, _ := msg.Marshal()
	out := outgoing{data: data, snapshot: true, image: fakeImage{[]byte("GOOD-payload")}, message: msg}
	newSender := func(tr Transport, maxWire int64) *Instance {
		return &Instance{cfg: Config{GroupID: "g", SendTimeout: time.Second, MaxWireBytes: maxWire}, transport: tr, deliveries: make(chan delivery, 1)}
	}

	st := &streamTransport{}
	n := newSender(st, DefaultMaxWireBytes)
	n.deliver(context.Background(), 3, out)
	if d := <-n.deliveries; d.err != nil || !d.snapshot || len(st.sent) != 0 || !bytes.Equal(st.message, data) || st.image == nil {
		t.Fatalf("streaming transport: %+v sent=%d", d, len(st.sent))
	}

	pt := &plainTransport{}
	n = newSender(pt, DefaultMaxWireBytes)
	n.deliver(context.Background(), 3, out)
	if d := <-n.deliveries; d.err != nil || len(pt.sent) != 1 {
		t.Fatalf("plain transport: %+v sent=%d", d, len(pt.sent))
	}
	var got raftpb.Message
	if err := got.Unmarshal(pt.sent[0]); err != nil {
		t.Fatal(err)
	}
	meta, payload, err := parseSnapshot(got.Snapshot.Data)
	if err != nil || meta.Image != nil || string(payload) != "GOOD-payload" || !sameSnapshot(got.Snapshot.Metadata, msg.Snapshot.Metadata) {
		t.Fatalf("self-contained message: %+v %q %v", meta, payload, err)
	}

	// An image over the wire limit is an error, never a truncated message.
	pt = &plainTransport{}
	n = newSender(pt, wireOverhead+4)
	n.deliver(context.Background(), 3, out)
	if d := <-n.deliveries; d.err == nil || len(pt.sent) != 0 {
		t.Fatalf("oversized image: %+v sent=%d", d, len(pt.sent))
	}
}

type sizedImage struct{ size int64 }

func (i sizedImage) Size() (int64, error)                        { return i.size, nil }
func (i sizedImage) WriteImage(context.Context, io.Writer) error { return errors.New("not written") }

type sizedMachine struct {
	*fakeMachine
	image SnapshotImage
}

func (m sizedMachine) CaptureImage() SnapshotImage { return m.image }

// An image whose frame could never be accepted by the receiver must not compact
// the log; a sendable one still does.
func TestPublishImageRefusesToCompactUnsendableImage(t *testing.T) {
	const maxWire = wireOverhead + 64<<10
	for _, c := range []struct {
		name string
		size int64
		ok   bool
	}{
		{"fits", 32 << 10, true},
		{"frame over MaxWireBytes", maxWire, false},
		{"empty", 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			machine := &fakeMachine{StateMachine: AdaptCache(cache.New())}
			n := Instance{storage: raft.NewMemoryStorage(), cache: sizedMachine{machine, sizedImage{c.size}},
				peers: map[uint64]Peer{1: {ID: 1, NodeID: "a"}}, removed: map[uint64]bool{}, operations: map[string]membershipRecord{},
				conf: raftpb.ConfState{Voters: []uint64{1}}, configIndex: 1, applied: 2,
				cfg: Config{SnapshotEntries: 2, MaxWireBytes: maxWire}}
			if err := n.storage.Append([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}); err != nil {
				t.Fatal(err)
			}
			err := n.maybeCheckpoint()
			snap, _ := n.storage.Snapshot()
			first, _ := n.storage.FirstIndex()
			if c.ok {
				if err != nil || n.image == nil || snap.Metadata.Index != 2 || first != 3 || n.snapshotIndex != 2 {
					t.Fatalf("sendable image not published: %v first=%d snap=%d", err, first, snap.Metadata.Index)
				}
				return
			}
			if err == nil || n.image != nil || n.snapshotIndex != 0 || snap.Metadata.Index != 0 || first != 1 {
				t.Fatalf("unsendable image changed storage: err=%v first=%d snap=%d", err, first, snap.Metadata.Index)
			}
		})
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: %s", what)
		}
	}
}
