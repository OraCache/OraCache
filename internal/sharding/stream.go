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
		if int(id) < len(q.Excluded) && q.Excluded[id] != 0 {
			continue
		}
		b, err := m.liveBucket(id)
		if err != nil || len(b.stream.Pending) == 0 {
			continue
		}
		// A later eviction may pay for an earlier Put in this stream. Send
		// the entire unacknowledged suffix, bounded by the bucket outbox.
		batch := &spb.EventBatch{Events: b.stream.Pending}
		return &spb.Result{
			Source:  &spb.Route{ShardId: m.shard, GroupId: m.group, Epoch: m.slots[id].epoch},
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

func (m *machine) outboxSpace() int {
	if m.target == "" || m.limit <= 0 {
		return math.MaxInt
	}
	free := m.limit - int(m.pendingCount.Load())
	if m.ready {
		free -= len(m.staging.stream.Pending)
	}
	return free
}

type streamProjection struct {
	sequence uint64
	bytes    int
}

// Project one more event without advancing the live stream. A caller can
// discard this projection if the event cannot be admitted.
func (m *machine) projectEvent(id uint32, p streamProjection, e *spb.Event) (streamProjection, error) {
	b, err := m.liveBucket(id)
	if err != nil {
		return p, err
	}
	if p.sequence == 0 {
		p.sequence = b.stream.Sequence
	}
	p.sequence++
	e.Sequence = p.sequence
	e.StreamId = m.streamID(id)
	if e.Sequence == 0 {
		return p, status.Error(codes.ResourceExhausted, "bucket sequence exhausted")
	}
	if m.target == "" {
		return p, nil
	}
	// A later Delete must fit an empty outbox even when the sequence
	// grows to ten bytes in both the event and the stream header.
	if !e.Delete {
		del := &spb.Event{StreamId: e.StreamId, Sequence: math.MaxUint64, Key: e.Key, Rev: e.Rev, Delete: true}
		if pendingSize(del)+streamHeaderSize(b.stream, math.MaxUint64) > m.bucketBytes {
			return p, status.Error(codes.ResourceExhausted, "key too large for replicated deletion")
		}
	}
	p.bytes += pendingSize(e)
	size := p.bytes + streamHeaderSize(b.stream, p.sequence)
	if size > m.bucketBytes {
		return p, status.Error(codes.ResourceExhausted, "event batch exceeds bucket outbox limit")
	}
	if size+b.pendingBytes > m.bucketBytes {
		return p, waitForOutbox
	}
	return p, nil
}

// A single write may evict keys in different buckets. Reserve every affected
// stream before mutating the shared LRU. ACKs can only free space.
func (m *machine) admit(events []*spb.Event) error {
	if m.target != "" && m.limit > 0 && len(events) > m.limit {
		return status.Error(codes.ResourceExhausted, "event batch exceeds replication outbox limit")
	}
	eventsFull, bytesFull := len(events) > m.outboxSpace(), false
	projected := make(map[uint32]streamProjection)
	for _, e := range events {
		id := bucketID(e.Key)
		p, err := m.projectEvent(id, projected[id], e)
		if err == waitForOutbox {
			// A later event may make the batch too large even after ACKs.
			bytesFull = true
		} else if err != nil {
			return err
		}
		projected[id] = p
	}
	if eventsFull || bytesFull {
		if m.rejectOutbox != nil {
			switch {
			case eventsFull && bytesFull:
				m.rejectOutbox("both")
			case eventsFull:
				m.rejectOutbox("events")
			default:
				m.rejectOutbox("bucket_bytes")
			}
		}
		return waitForOutbox
	}
	return nil
}
