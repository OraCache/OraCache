package sharding

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"slices"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/protobuf/proto"
)

func (b *bucket) image() (*spb.Image, error) {
	if b == nil {
		return nil, nil
	}
	data, err := b.data.Checkpoint()
	if err != nil {
		return nil, err
	}
	return &spb.Image{Store: data, Stream: proto.Clone(b.stream).(*spb.Stream)}, nil
}

func (m *machine) restoreImage(id uint32, img *spb.Image) (*bucket, error) {
	s := img.GetStream()
	if s == nil {
		return nil, fmt.Errorf("invalid bucket image")
	}
	b := &bucket{stream: s}
	if err := m.restoreStream(id, b); err != nil {
		return nil, err
	}
	b.data, _ = store.New(m.data.Config())
	if err := b.data.Restore(img.Store); err != nil {
		return nil, err
	}
	return b, nil
}

func (m *machine) restoreStream(id uint32, b *bucket) error {
	s := b.stream
	b.pendingBytes = pendingSize(s.Pending...)
	if m.region == m.master && b.pendingBytes+m.streamHeaderSize(s, s.Sequence) > outboxBytes {
		return fmt.Errorf("bucket outbox exceeds limit")
	}
	through := s.Sequence
	for r, ack := range s.Acknowledged {
		if !m.destination(r) || ack > s.Sequence {
			return fmt.Errorf("invalid ack")
		}
	}
	for _, r := range m.regions {
		if m.destination(r) {
			through = min(through, s.Acknowledged[r])
		}
	}
	if uint64(len(s.Pending)) != s.Sequence-through {
		return fmt.Errorf("incomplete outbox")
	}
	for i, e := range s.Pending {
		if e.GetSequence() != through+uint64(i)+1 || e.StreamId != m.streamID(id) || bucketID(e.Key) != id {
			return fmt.Errorf("invalid outbox event")
		}
	}

	return nil
}

// TransferID is zero once temporary transfer state has been released.
func (m *machine) TransferID() uint64 { return m.transfer.GetId() }

// Capture the shared LRU once. Encoding the potentially large Store runs
// outside the Raft owner loop on the same immutable snapshot as the metadata.
func (m *machine) CaptureCheckpoint() func(context.Context, io.Writer) error {
	encode := m.data.CaptureCheckpoint()
	meta, err := m.metadata()
	return func(ctx context.Context, w io.Writer) error {
		if err != nil {
			return err
		}
		if err := binary.Write(w, binary.BigEndian, uint64(len(meta))); err != nil {
			return err
		}
		if _, err := w.Write(meta); err != nil {
			return err
		}
		return encode(ctx, w)
	}
}

func (m *machine) Checkpoint() ([]byte, error) {
	var buf bytes.Buffer
	err := m.CaptureCheckpoint()(context.Background(), &buf)
	return buf.Bytes(), err
}

func (m *machine) metadata() ([]byte, error) {
	p := &spb.Checkpoint{
		GroupId: m.group, Region: m.region, MasterRegion: m.master, Regions: m.regions, SourceGroupId: m.sourceGroupID,
		Revision: m.revision, Buckets: make(map[uint32]*spb.BucketState), OutboxLimit: int64(m.limit),
		Transfer: m.transfer, Export: m.export, Applied: m.applied, Ready: m.ready,
	}
	for i, s := range m.slots {
		if s.live == nil && s.last == 0 {
			continue
		}
		var img *spb.Image
		if s.live != nil {
			img = &spb.Image{Stream: s.live.stream}
		}
		p.Buckets[uint32(i)] = &spb.BucketState{Epoch: s.epoch, Image: img, LastTransfer: s.last, LastStep: s.step}
	}
	var err error
	p.Staging, err = m.staging.image()
	if err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(p)
}

func (m *machine) Restore(data []byte) error {
	var p spb.Checkpoint
	if len(data) < 8 || binary.BigEndian.Uint64(data) > uint64(len(data)-8) {
		return fmt.Errorf("invalid checkpoint size")
	}
	end := 8 + binary.BigEndian.Uint64(data)
	if err := proto.Unmarshal(data[8:end], &p); err != nil {
		return err
	}
	if p.GroupId != m.group || p.Region != m.region || p.MasterRegion != m.master || !slices.Equal(p.Regions, m.regions) {
		return fmt.Errorf("different checkpoint topology")
	}
	if p.SourceGroupId != m.sourceGroupID {
		return fmt.Errorf("checkpoint replication source %q differs from local source %q", p.SourceGroupId, m.sourceGroupID)
	}
	if p.OutboxLimit != int64(m.limit) {
		return fmt.Errorf("checkpoint outbox limit %d differs from local limit %d", p.OutboxLimit, m.limit)
	}
	next := machine{
		data: m.data, pendingCount: m.pendingCount, limit: m.limit, group: m.group, region: m.region,
		shard: m.shard, master: m.master, regions: m.regions, sourceGroupID: m.sourceGroupID,
		revision: p.Revision, transfer: p.Transfer, export: p.Export, applied: p.Applied, ready: p.Ready,
	}
	pending := 0
	for id, state := range p.Buckets {
		if id >= count || state == nil {
			return fmt.Errorf("invalid bucket")
		}
		s := &next.slots[id]
		s.epoch, s.last, s.step = state.Epoch, state.LastTransfer, state.LastStep
		if state.Image != nil {
			if s.epoch == 0 || state.Image.Stream == nil {
				return fmt.Errorf("invalid live bucket")
			}
			s.live = &bucket{data: next.data, stream: state.Image.Stream}
			if err := m.restoreStream(id, s.live); err != nil {
				return err
			}
			pending += len(s.live.stream.Pending)
		}
	}
	t := p.Transfer
	if t == nil {
		if p.Export != nil || p.Staging != nil || p.Ready || p.Applied != 0 {
			return fmt.Errorf("orphaned transfer")
		}
	} else if t.Bucket >= count || t.Id <= next.slots[t.Bucket].last {
		return fmt.Errorf("invalid transfer")
	} else if p.Staging != nil {
		if !m.owns(t.To) || next.slots[t.Bucket].live != nil || p.Export != nil {
			return fmt.Errorf("invalid staging")
		}
		b, err := m.restoreImage(t.Bucket, p.Staging)
		if err != nil {
			return err
		}
		next.staging = b
	} else {
		next.changeBytes = changesSize(p.Export.GetChanges()...)
		if !m.owns(t.From) || p.Export == nil || p.Export.Snapshot != nil || next.changeBytes > journalBytes ||
			next.slots[t.Bucket].live == nil || next.slots[t.Bucket].epoch != t.From.Epoch || p.Ready || p.Applied != 0 {
			return fmt.Errorf("invalid export")
		}
	}
	if err := next.data.Restore(data[end:]); err != nil {
		return err
	}
	if next.ready {
		if next.staging == nil {
			return fmt.Errorf("missing reserved bucket")
		}
		if err := next.data.ReserveImport(next.staging.data, next.region == next.master); err != nil {
			return err
		}
	}
	if next.pendingCount != nil {
		next.pendingCount.Store(int64(pending))
	}
	*m = next
	return nil
}
