package sharding

import (
	"math"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Include protobuf tags and length prefixes. Each event is immutable after
// admission, so the encoded sizes of the repeated fields are additive.
func pendingSize(events ...*spb.Event) int {
	return proto.Size(&spb.Stream{Pending: events})
}

func streamHeaderSize(s *spb.Stream, seq uint64) int {
	return len(s.ProtoReflect().GetUnknown()) + proto.Size(&spb.Stream{Sequence: seq})
}

// Scan in round-robin order. A switching bucket must not stall other streams.
func (m *machine) pending(q *spb.Pending) (*spb.Result, error) {
	if m.target == "" || q.GetRegion() != m.target {
		return nil, invalid
	}
	for i := range count {
		id := (q.StartBucket + i) % count
		s := &m.slots[id]
		if s.live == nil || (m.export.GetSealed() && m.transfer.Bucket == id) {
			continue
		}
		stream := s.live.stream
		if len(stream.Pending) == 0 {
			continue
		}
		// A later eviction may pay for an earlier Put in this stream. Send
		// the entire unacknowledged suffix, bounded by the bucket outbox.
		batch := &spb.EventBatch{Events: stream.Pending}
		return &spb.Result{
			Source:  &spb.Route{ShardId: m.shard, GroupId: m.group, Epoch: s.epoch},
			Pending: proto.Clone(batch).(*spb.EventBatch),
		}, nil
	}
	return &spb.Result{}, nil
}

func (m *machine) ack(b *bucket, a *spb.Ack) error {
	if m.target == "" || a.GetRegion() != m.target {
		return invalid
	}
	s := b.stream
	// The only destination receives a contiguous suffix. A repeated ACK
	// cannot advance the cursor past the events it actually received.
	prev := s.Sequence - uint64(len(s.Pending))
	if a.Sequence <= prev {
		return nil
	}
	first := a.FirstSequence
	if first == 0 {
		first = a.Sequence
	}
	if first > prev+1 || first > a.Sequence || a.Sequence > s.Sequence {
		return status.Error(codes.FailedPrecondition, "unexpected ack sequence")
	}
	n := a.Sequence - prev
	b.pendingBytes -= pendingSize(s.Pending[:n]...)
	clear(s.Pending[:n])
	s.Pending = s.Pending[n:]
	return nil
}

// A single write may evict keys in different buckets. Reserve every affected
// stream before mutating the shared LRU. ACKs can only free space.
func (m *machine) admit(events []*spb.Event) error {
	required := len(events)
	if m.ready {
		required += len(m.staging.stream.Pending)
	}
	full := false
	if m.limit > 0 && m.target != "" {
		if len(events) > m.limit {
			return status.Error(codes.ResourceExhausted, "event batch exceeds replication outbox limit")
		}
		full = m.pendingCount.Load()+int64(required) > int64(m.limit)
	}
	// A single import can evict many keys in the same bucket. Project just
	// the new events without mutating counters until admission succeeds.
	type projection struct {
		sequence uint64
		bytes    int
	}
	projected := make(map[uint32]projection)
	for _, e := range events {
		id := bucketID(e.Key)
		b, err := m.lookup(id, m.local(e.Key))
		if err != nil {
			return err
		}
		p, ok := projected[id]
		if !ok {
			p.sequence = b.stream.Sequence
		}
		p.sequence++
		e.Sequence = p.sequence
		e.StreamId = m.streamID(id)
		if e.Sequence == 0 {
			return status.Error(codes.ResourceExhausted, "bucket sequence exhausted")
		}
		if m.target != "" {
			// A later Delete must fit an empty outbox even when the sequence
			// grows to ten bytes in both the event and the stream header.
			if !e.Delete {
				del := &spb.Event{StreamId: e.StreamId, Sequence: math.MaxUint64, Key: e.Key, Rev: e.Rev, Delete: true}
				if pendingSize(del)+streamHeaderSize(b.stream, math.MaxUint64) > outboxBytes {
					return status.Error(codes.ResourceExhausted, "key too large for replicated deletion")
				}
			}
			p.bytes += pendingSize(e)
		}
		projected[id] = p
	}
	if m.target != "" {
		for id, p := range projected {
			b := m.slots[id].live
			size := p.bytes + streamHeaderSize(b.stream, p.sequence)
			if size > outboxBytes {
				return status.Error(codes.ResourceExhausted, "event batch exceeds bucket outbox limit")
			}
			if size+b.pendingBytes > outboxBytes {
				full = true
			}
		}
	}
	if full {
		return waitForOutbox
	}
	return nil
}
