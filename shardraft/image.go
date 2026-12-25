package shardraft

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SnapshotImage is an immutable image of a state machine at one applied index.
// WriteImage may be called any number of times, also concurrently, and must
// produce exactly Size bytes without touching live state.
type SnapshotImage interface {
	Size() (int64, error)
	WriteImage(ctx context.Context, w io.Writer) error
}

// imageStateMachine is the optional streaming checkpoint of a StateMachine.
// CaptureImage runs on the owner between applies. ReadImage runs off the owner
// and must not touch live state; RestoreImage installs a read image atomically
// on the owner. A machine without these methods keeps the Checkpoint path.
type imageStateMachine interface {
	CaptureImage() SnapshotImage
	ReadImage(ctx context.Context, r io.Reader, size int64) (SnapshotImage, error)
	RestoreImage(SnapshotImage) error
}

// SnapshotTransport streams a snapshot image next to its metadata-only
// raftpb.MsgSnap. The receiving side calls Instance.ReceiveSnapshot with a body
// of u32 big-endian message length, the message and the image, exactly length
// bytes in total. A Transport without it receives a self-contained MsgSnap.
type SnapshotTransport interface {
	Transport
	SendSnapshot(ctx context.Context, group string, to uint64, message []byte, image SnapshotImage) error
}

// imageRef is the placeholder in snapshot metadata. The bytes are not in Data.
type imageRef struct{ ID string }

// publishedImage is the immutable source for the snapshot held in Storage.
type publishedImage struct {
	id    string
	index uint64
	term  uint64
	conf  raftpb.ConfState
	image SnapshotImage
}

type stagedSnapshot struct {
	msg   raftpb.Message
	id    string
	image SnapshotImage
}

func transferID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func validTransferID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 16
}

func frameSnapshotMeta(meta snapshotMetadata, limit int) ([]byte, error) {
	header, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if uint64(len(header)) > uint64(^uint32(0)) || len(header) > limit-4 {
		return nil, fmt.Errorf("checkpoint metadata exceeds transport limit")
	}
	data := make([]byte, 4, 4+len(header))
	binary.BigEndian.PutUint32(data, uint32(len(header)))
	return append(data, header...), nil
}

// parseSnapshot splits Snapshot.Data into the replicated registry and the
// state machine payload that follows it.
func parseSnapshot(data []byte) (snapshotMetadata, []byte, error) {
	var meta snapshotMetadata
	if len(data) < 4 {
		return meta, nil, fmt.Errorf("missing snapshot metadata")
	}
	size := uint64(binary.BigEndian.Uint32(data))
	if size > uint64(len(data)-4) {
		return meta, nil, fmt.Errorf("invalid snapshot metadata length")
	}
	if err := json.Unmarshal(data[4:4+size], &meta); err != nil {
		return meta, nil, err
	}
	if (meta.Version != 1 && meta.Version != 2) || meta.Peers == nil || meta.Removed == nil || meta.Operations == nil {
		return meta, nil, fmt.Errorf("invalid snapshot metadata")
	}
	if meta.Image != nil && !validTransferID(meta.Image.ID) {
		return meta, nil, fmt.Errorf("invalid snapshot image placeholder")
	}
	return meta, data[4+size:], nil
}

// snapshotImageID reports whether Snapshot.Data is a placeholder for an image.
func snapshotImageID(data []byte) (string, bool) {
	meta, _, err := parseSnapshot(data)
	if err != nil || meta.Image == nil {
		return "", false
	}
	return meta.Image.ID, true
}

func sameSnapshot(a, b raftpb.SnapshotMetadata) bool {
	ca, _ := a.ConfState.Marshal()
	cb, _ := b.ConfState.Marshal()
	return a.Index == b.Index && a.Term == b.Term && bytes.Equal(ca, cb)
}

// snapshotTimeout bounds incoming image transfers.
func (n *Instance) snapshotTimeout() time.Duration {
	return max(60*n.cfg.SendTimeout, n.cfg.SnapshotSendTimeout)
}

// The immutable image needs no background encoding before publication.
func (n *Instance) publishImage(machine imageStateMachine, r checkpointResult, meta snapshotMetadata) error {
	image := machine.CaptureImage()
	r.capture = time.Since(r.start)
	id, err := transferID()
	if err != nil {
		return err
	}
	meta.Image = &imageRef{ID: id}
	r.data, r.err = frameSnapshotMeta(meta, int(min(n.cfg.MaxWireBytes-wireOverhead, int64(^uint(0)>>1))))
	if r.err == nil {
		r.err = n.checkSendable(r.data, image)
		if errors.Is(r.err, errSnapshotTooLarge) {
			// The inline checkpoint stores long keys once, not once per version.
			if fallback, ok := machine.(checkpointCapturer); ok {
				meta.Image = nil
				return n.startCheckpoint(r, meta, fallback.CaptureCheckpoint())
			}
		}
	}
	r.image = &publishedImage{id: id, index: r.index, conf: r.conf, image: image}
	return n.finishCheckpoint(r)
}

// msgSlack covers the MsgSnap fields around Snapshot.Data (type, ids, term,
// index, ConfState); the real message is marshaled later by Raft.
const msgSlack = 4096

// checkSendable verifies, with the exact image size and the placeholder
// metadata, that ReceiveSnapshot would accept the stream: the message within
// wireOverhead and the whole frame within MaxWireBytes. The Store part of Size
// is known at capture; the outbox part is encoded once, bounded by OutboxLimit
// rather than Store bytes, and the sender reuses it.
func (n *Instance) checkSendable(data []byte, image SnapshotImage) error {
	size, err := image.Size()
	if err != nil {
		return err
	}
	msg := int64(len(data)) + msgSlack
	if size <= 0 {
		return fmt.Errorf("invalid checkpoint image size %d", size)
	}
	if msg > wireOverhead || size > n.cfg.MaxWireBytes-4-msg {
		return fmt.Errorf("%w: image of %d bytes with %d bytes of metadata", errSnapshotTooLarge, size, len(data))
	}
	return nil
}

// imageFor returns the local source for a metadata-only MsgSnap, bound to its
// exact index, term, configuration and image identity.
func (n *Instance) imageFor(m raftpb.Message) *publishedImage {
	id, _ := snapshotImageID(m.Snapshot.Data)
	p := n.image
	if p == nil || p.id != id || !sameSnapshot(m.Snapshot.Metadata, raftpb.SnapshotMetadata{ConfState: p.conf, Index: p.index, Term: p.term}) {
		return nil
	}
	return p
}

// inlineSnapshot builds the self-contained message for a Transport that cannot
// stream. This is the only place an image is copied into one buffer.
func (n *Instance) inlineSnapshot(ctx context.Context, m outgoing) ([]byte, error) {
	meta, _, err := parseSnapshot(m.message.Snapshot.Data)
	if err != nil {
		return nil, err
	}
	meta.Image = nil
	size, err := m.image.Size()
	if err != nil {
		return nil, err
	}
	limit := n.cfg.MaxWireBytes - wireOverhead
	if size > limit {
		return nil, fmt.Errorf("checkpoint exceeds transport limit")
	}
	header, err := frameSnapshotMeta(meta, int(limit))
	if err != nil {
		return nil, err
	}
	buf := bytes.NewBuffer(make([]byte, 0, int64(len(header))+size))
	buf.Write(header)
	if err := m.image.WriteImage(ctx, buf); err != nil {
		return nil, err
	}
	msg := m.message
	msg.Snapshot.Data = buf.Bytes()
	return msg.Marshal()
}

// snapshotBody frames a metadata-only message and an image as a stream. The
// writer goroutine ends when the reader is closed or ctx is cancelled.
func snapshotBody(ctx context.Context, message []byte, image SnapshotImage) (io.ReadCloser, int64, error) {
	size, err := image.Size()
	if err != nil {
		return nil, 0, err
	}
	pr, pw := io.Pipe()
	go func() {
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(message)))
		err := func() error {
			if _, err := pw.Write(l[:]); err != nil {
				return err
			}
			if _, err := pw.Write(message); err != nil {
				return err
			}
			return image.WriteImage(ctx, pw)
		}()
		pw.CloseWithError(err)
	}()
	return pr, 4 + int64(len(message)) + size, nil
}

// ReceiveSnapshot is the receiving boundary of SnapshotTransport. It validates
// the frame, stages the image and hands it to the owner
// together with the message. Nothing changes the live state here: the owner
// installs the image only if Raft accepts the snapshot. Rejected, truncated,
// cancelled and timed-out transfers leave no trace. One transfer is accepted at
// a time.
// In opt-in stream recovery the owner instead fences access and releases the
// old arena before decoding. A failed transfer leaves the fence in place.
func (n *Instance) ReceiveSnapshot(ctx context.Context, group string, body io.Reader, length int64) error {
	if group != n.wireGroup {
		return status.Error(codes.InvalidArgument, "wrong Raft group or incompatible FSM configuration")
	}
	machine, ok := n.cache.(imageStateMachine)
	if !ok {
		return status.Error(codes.Unimplemented, "state machine does not accept snapshot streams")
	}
	if length < 4 || length > n.cfg.MaxWireBytes {
		return status.Error(codes.InvalidArgument, "snapshot stream length out of range")
	}
	if !n.Status().Running {
		return unavailable("instance is not running")
	}
	select {
	case n.snapshotSlot <- struct{}{}:
		defer func() { <-n.snapshotSlot }()
	default:
		return status.Error(codes.ResourceExhausted, "a snapshot transfer is already in progress")
	}
	ctx, cancel := context.WithTimeout(ctx, n.snapshotTimeout())
	defer cancel()
	body = io.LimitReader(ctxBody{ctx, body}, length)

	var l [4]byte
	if _, err := io.ReadFull(body, l[:]); err != nil {
		return status.Error(codes.InvalidArgument, "truncated snapshot stream")
	}
	msgLen := int64(binary.BigEndian.Uint32(l[:]))
	if msgLen == 0 || msgLen > wireOverhead || msgLen > length-4 {
		return status.Error(codes.InvalidArgument, "invalid snapshot message length")
	}
	data := make([]byte, msgLen)
	if _, err := io.ReadFull(body, data); err != nil {
		return status.Error(codes.InvalidArgument, "truncated snapshot message")
	}
	var m raftpb.Message
	if err := m.Unmarshal(data); err != nil {
		return status.Error(codes.InvalidArgument, "invalid Raft message")
	}
	if !n.known.Load().(map[uint64]bool)[m.From] || m.From == n.cfg.PeerID || m.To != n.cfg.PeerID || m.Type != raftpb.MsgSnap || m.Snapshot == nil {
		return status.Error(codes.InvalidArgument, "invalid Raft message source, target or type")
	}
	meta, payload, err := parseSnapshot(m.Snapshot.Data)
	md := m.Snapshot.Metadata
	if err != nil || meta.Image == nil || len(payload) != 0 || md.Index == 0 || md.Term == 0 {
		return status.Error(codes.InvalidArgument, "snapshot message is not an image placeholder")
	}
	size := length - 4 - msgLen
	if size <= 0 {
		return status.Error(codes.InvalidArgument, "snapshot stream has no image")
	}
	staged := stagedSnapshot{msg: m, id: meta.Image.ID}
	if n.cfg.StreamRecovery {
		if meta.Version == 2 && (meta.IdempotencyPolicy == "" || meta.IdempotencyPolicy != n.cfg.IdempotencyPolicy) {
			return status.Error(codes.InvalidArgument, "incompatible snapshot policy")
		}
		if err := n.validateStreamRegistry(meta, md); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		if err := n.offerStream(ctx, m); err != nil {
			return err
		}
		runtime.GC()
	}
	staged.image, err = machine.ReadImage(ctx, body, size)
	if err != nil {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Error(codes.InvalidArgument, "invalid snapshot image: "+err.Error())
	}
	select {
	case n.snapshots <- staged:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-n.stop:
		return unavailable("instance stopping")
	case <-n.done:
		return unavailable("instance stopped")
	}
}

type ctxBody struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxBody) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
