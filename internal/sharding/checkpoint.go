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

// ValidateCheckpointBudget runs once, before bootstrap. Every permanent
// state must fit, including a full Store and all outbound replication queues.
// Transfer journals and staging are temporary and can defer compaction.
func (m *machine) ValidateCheckpointBudget(limit int64) error {
	header := m.checkpointHeader()
	// 128 bytes per bucket covers epoch, fence, step, sequence and all
	// nested protobuf tags and length prefixes, even with 64-bit counters.
	metadata := int64(8 + proto.Size(header) + int(count)*128)
	var outbox int64
	if m.target != "" {
		outbox = int64(count) * outboxBytes
	}
	if size := m.data.MaxBucketCheckpointBytes(); size > limit-metadata-outbox {
		return fmt.Errorf("checkpoint needs up to %d bytes for Store, %d for replication and %d for metadata, available %d", size, outbox, metadata, limit)
	}
	return nil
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
	if m.target == "" && len(s.Pending) != 0 || uint64(len(s.Pending)) > s.Sequence {
		return fmt.Errorf("invalid outbox length")
	}
	if b.pendingBytes+streamHeaderSize(s, s.Sequence) > outboxBytes {
		return fmt.Errorf("bucket outbox exceeds limit")
	}
	through := s.Sequence - uint64(len(s.Pending))
	for i, e := range s.Pending {
		if e.GetSequence() != through+uint64(i)+1 || e.StreamId != m.streamID(id) || bucketID(e.Key) != id {
			return fmt.Errorf("invalid outbox event")
		}
	}
	return nil
}

// TransferID is zero once temporary transfer state has been released.
func (m *machine) TransferID() uint64 { return m.transfer.GetId() }

// Events are immutable after admission. ACK and TRIM clear pointers in the
// live slices, so the worker must own the slices.
func freezeStream(s *spb.Stream) *spb.Stream {
	frozen := &spb.Stream{
		Sequence: s.Sequence,
		Pending:  slices.Clone(s.Pending),
	}
	frozen.ProtoReflect().SetUnknown(s.ProtoReflect().GetUnknown())
	return frozen
}

// Capture both LRUs at the same Raft index. JSON and protobuf encoding,
// including the temporary bucket, belongs to the checkpoint worker.
func (m *machine) CaptureCheckpoint() func(context.Context, io.Writer) error {
	encode := m.data.CaptureBucketCheckpoint()
	p := m.freezeMetadata()
	var staging func(context.Context, io.Writer) error
	if m.staging != nil {
		p.Staging = &spb.Image{Stream: freezeStream(m.staging.stream)}
		staging = m.staging.data.CaptureBucketCheckpoint()
	}
	return func(ctx context.Context, w io.Writer) error {
		if staging != nil {
			var buf bytes.Buffer
			if err := staging(ctx, &buf); err != nil {
				return err
			}
			p.Staging.Store = buf.Bytes()
		}
		meta, err := proto.MarshalOptions{Deterministic: true}.Marshal(p)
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

func (m *machine) checkpointHeader() *spb.Checkpoint {
	return &spb.Checkpoint{
		GroupId: m.group, Region: m.region, MasterRegion: m.master, TargetRegion: m.target, SourceGroupId: m.sourceGroupID,
		OutboxLimit: int64(m.limit),
	}
}

func (m *machine) freezeMetadata() *spb.Checkpoint {
	p := m.checkpointHeader()
	p.Buckets = make(map[uint32]*spb.BucketState)
	p.Transfer, p.Applied, p.Ready = m.transfer, m.applied, m.ready
	if j := m.export; j != nil {
		p.Export = &spb.Journal{Position: j.Position, Sealed: j.Sealed, Changes: slices.Clone(j.Changes)}
	}
	for i, s := range m.slots {
		if s.live == nil && s.last == 0 {
			continue
		}
		var img *spb.Image
		if s.live != nil {
			img = &spb.Image{Stream: freezeStream(s.live.stream)}
		}
		p.Buckets[uint32(i)] = &spb.BucketState{Epoch: s.epoch, Image: img, LastTransfer: s.last, LastStep: s.step}
	}
	return p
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
	if p.GroupId != m.group || p.Region != m.region || p.MasterRegion != m.master || p.TargetRegion != m.target {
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
		shard: m.shard, master: m.master, target: m.target, sourceGroupID: m.sourceGroupID,
		transfer: p.Transfer, export: p.Export, applied: p.Applied, ready: p.Ready,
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
	var reserved *store.Store
	if next.ready {
		if next.staging == nil {
			return fmt.Errorf("missing reserved bucket")
		}
		reserved = next.staging.data
	}
	if err := next.data.RestoreWithImport(data[end:], reserved, next.region == next.master); err != nil {
		return err
	}
	next.pendingCount.Store(int64(pending))
	*m = next
	return nil
}
