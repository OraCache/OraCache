package sharding

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/protobuf/proto"
)

// Two big-endian lengths frame the checkpoint protobuf and optional staging
// arena. The live arena occupies the rest of the snapshot.
const imageMagic = "ORACSHD1"
const imageHeader = 24

type stateImage struct {
	meta          *spb.Checkpoint
	live, staging *store.Image
	next          *machine
	pending       int64
}

func (m *machine) CaptureImage() shardraft.SnapshotImage {
	img := &stateImage{meta: m.freezeMetadata(), live: m.data.CaptureImage()}
	if m.staging != nil {
		img.staging = m.staging.data.CaptureImage()
	}
	return img
}

func (img *stateImage) Size() (int64, error) {
	size := int64(imageHeader+proto.Size(img.meta)) + img.live.Size()
	if img.staging != nil {
		size += img.staging.Size()
	}
	return size, nil
}

func (img *stateImage) WriteImage(ctx context.Context, w io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	meta, err := proto.MarshalOptions{Deterministic: true}.Marshal(img.meta)
	if err != nil {
		return err
	}
	var h [imageHeader]byte
	copy(h[:], imageMagic)
	binary.BigEndian.PutUint64(h[8:], uint64(len(meta)))
	if img.staging != nil {
		binary.BigEndian.PutUint64(h[16:], uint64(img.staging.Size()))
	}
	if _, err = w.Write(h[:]); err != nil {
		return err
	}
	if _, err = w.Write(meta); err != nil {
		return err
	}
	if img.staging != nil {
		if err := img.staging.WriteImage(ctx, w); err != nil {
			return err
		}
	}
	return img.live.WriteImage(ctx, w)
}

// ReleaseForRestore requires the owner to fence all application access first.
func (m *machine) ReleaseForRestore() {
	m.data.ReleaseForRestore()
	clear(m.slots[:])
	m.transfer, m.export, m.staging = nil, nil, nil
	m.pages = nil
	m.pendingCount.Store(0)
}

func readImageHeader(r io.Reader, size int64) (uint64, uint64, error) {
	var h [imageHeader]byte
	if size < imageHeader {
		return 0, 0, io.ErrUnexpectedEOF
	}
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, 0, err
	}
	n, staging := binary.BigEndian.Uint64(h[8:]), binary.BigEndian.Uint64(h[16:])
	remaining := uint64(size - imageHeader)
	if string(h[:8]) != imageMagic || n > remaining || staging >= remaining-n {
		return 0, 0, fmt.Errorf("invalid sharding image header")
	}
	return n, staging, nil
}

func (m *machine) ReadImage(ctx context.Context, r io.Reader, size int64) (shardraft.SnapshotImage, error) {
	n, staging, err := readImageHeader(r, size)
	if err != nil {
		return nil, err
	}
	remaining := uint64(size - imageHeader)
	meta, err := io.ReadAll(io.LimitReader(r, int64(n)))
	if err != nil {
		return nil, err
	}
	if uint64(len(meta)) != n {
		return nil, io.ErrUnexpectedEOF
	}
	img := &stateImage{meta: new(spb.Checkpoint)}
	if err := proto.Unmarshal(meta, img.meta); err != nil {
		return nil, err
	}
	if (img.meta.Staging != nil) != (staging != 0) || len(img.meta.Staging.GetStore()) != 0 {
		return nil, fmt.Errorf("invalid staging image")
	}
	if staging != 0 {
		img.staging, err = m.data.ReadImage(ctx, r, int64(staging))
		if err != nil {
			return nil, err
		}
	}
	if err := m.prepareMetadata(img); err != nil {
		return nil, err
	}
	img.live, err = m.data.ReadImage(ctx, r, int64(remaining-n-staging))
	if err != nil {
		return nil, err
	}
	return img, nil
}

func (m *machine) RestoreImage(image shardraft.SnapshotImage) error {
	img, ok := image.(*stateImage)
	if !ok || img == nil || img.next == nil || img.next.data != m.data {
		return fmt.Errorf("unsupported sharding image %T", image)
	}
	return m.install(img, nil)
}
