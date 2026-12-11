package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
)

// The regional checkpoint image: "ORACNSM1", the replication state length u32
// LE and its JSON (empty when replication is not configured), then the Store
// image. The Store part is never re-encoded.
const stateImageMagic = "ORACNSM1"

type stateImage struct {
	store   *store.Image
	replica *replication.State // frozen outbox state, if configured
	once    sync.Once
	repl    []byte
	err     error
}

var (
	_ shardraft.SnapshotImage = (*stateImage)(nil)
	_ interface {
		CaptureImage() shardraft.SnapshotImage
		ReadImage(context.Context, io.Reader, int64) (shardraft.SnapshotImage, error)
		RestoreImage(shardraft.SnapshotImage) error
	} = (*StateMachine)(nil)
)

// CaptureImage runs between applies. The outbox is copied, the Store is frozen
// in O(versions) and JSON encoding of the outbox waits until the image is sent.
func (m *StateMachine) CaptureImage() shardraft.SnapshotImage {
	img := &stateImage{store: m.s.CaptureImage()}
	if m.replConfigured {
		img.replica = m.replication.Frozen()
	}
	return img
}

func (i *stateImage) encoded() ([]byte, error) {
	i.once.Do(func() {
		if i.replica != nil {
			i.repl, i.err = i.replica.Checkpoint()
		}
	})
	return i.repl, i.err
}

func (i *stateImage) Size() (int64, error) {
	repl, err := i.encoded()
	return int64(len(stateImageMagic)+4+len(repl)) + i.store.Size(), err
}

func (i *stateImage) WriteImage(ctx context.Context, w io.Writer) error {
	repl, err := i.encoded()
	if err != nil {
		return err
	}
	head := make([]byte, 0, len(stateImageMagic)+4)
	head = binary.LittleEndian.AppendUint32(append(head, stateImageMagic...), uint32(len(repl)))
	if _, err := w.Write(head); err != nil {
		return err
	}
	if _, err := w.Write(repl); err != nil {
		return err
	}
	return i.store.WriteImage(ctx, w)
}

// ReadImage validates the Store part into detached memory. It touches no live
// state and may run on a transport goroutine.
func (m *StateMachine) ReadImage(ctx context.Context, r io.Reader, size int64) (shardraft.SnapshotImage, error) {
	var head [len(stateImageMagic) + 4]byte
	if size < int64(len(head)) {
		return nil, errors.New("node: image shorter than its header")
	}
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, err
	}
	if string(head[:len(stateImageMagic)]) != stateImageMagic {
		return nil, errors.New("node: bad image magic")
	}
	n := int64(binary.LittleEndian.Uint32(head[len(stateImageMagic):]))
	if n > size-int64(len(head)) || (n != 0) != m.replConfigured {
		return nil, errors.New("node: image replication state does not match this node")
	}
	repl, err := io.ReadAll(io.LimitReader(r, n))
	if err != nil {
		return nil, err
	}
	if int64(len(repl)) != n {
		return nil, io.ErrUnexpectedEOF
	}
	st, err := m.s.ReadImage(ctx, r, size-int64(len(head))-n)
	if err != nil {
		return nil, err
	}
	img := &stateImage{store: st, repl: repl}
	img.once.Do(func() {})
	return img, nil
}

// RestoreImage runs on the owner. The replication state is validated first, so
// a failure changes nothing.
func (m *StateMachine) RestoreImage(image shardraft.SnapshotImage) error {
	img, ok := image.(*stateImage)
	if !ok {
		return fmt.Errorf("node: unsupported snapshot image %T", image)
	}
	restored := m.replication
	if m.replConfigured {
		var err error
		if restored, err = m.replication.Restored(img.repl); err != nil {
			return err
		}
	}
	if err := m.s.RestoreImage(img.store); err != nil {
		return err
	}
	m.replication = restored
	m.outboxPending.Store(int64(restored.Pending()))
	return nil
}

// restoreInline installs an image carried inside Snapshot.Data by a transport
// that cannot stream.
func (m *StateMachine) restoreInline(data []byte) error {
	img, err := m.ReadImage(context.Background(), bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return err
	}
	return m.RestoreImage(img)
}
