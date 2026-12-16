package sharding

import (
	"slices"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (m *machine) destination(region string) bool {
	return m.region == m.master && region != m.master && slices.Contains(m.regions, region)
}

// Until the slowest region catches up, ACKs may grow every cursor without
// freeing any events. Bound them by the new sequence, including varint growth.
// Size the additional repeated field separately so admission never mutates s.
func (m *machine) outboxSize(s *spb.Stream, next *spb.Event) int {
	seq := s.Sequence
	size := len(s.ProtoReflect().GetUnknown())
	if next != nil {
		seq = next.Sequence
		size += proto.Size(&spb.Stream{Pending: []*spb.Event{next}})
	}
	cursors := make(map[string]uint64, len(m.regions))
	for _, region := range m.regions {
		if region != m.master {
			cursors[region] = seq
		}
	}
	return size + proto.Size(&spb.Stream{Sequence: seq, Acknowledged: cursors, Pending: s.Pending})
}

// Scan in round-robin order. A switching bucket must not stall other streams.
func (m *machine) pending(q *spb.Pending) (*spb.Result, error) {
	if !m.destination(q.GetRegion()) {
		return nil, invalid
	}
	for i := range count {
		id := (q.StartBucket + i) % count
		s := &m.slots[id]
		if s.live == nil || (m.export.GetSealed() && m.transfer.Bucket == id) {
			continue
		}
		stream := s.live.stream
		next := stream.Acknowledged[q.Region] + 1
		if next == 0 || next > stream.Sequence {
			continue
		}
		offset := next - stream.Pending[0].Sequence
		// A later eviction may pay for an earlier Put in this stream. Send
		// the entire unacknowledged suffix, bounded by the bucket outbox.
		batch := &spb.EventBatch{Events: stream.Pending[offset:]}
		return &spb.Result{
			Source:  &spb.Route{ShardId: m.shard, GroupId: m.group, Epoch: s.epoch},
			Pending: proto.Clone(batch).(*spb.EventBatch),
		}, nil
	}
	return &spb.Result{}, nil
}

func (m *machine) ack(b *bucket, a *spb.Ack) error {
	if !m.destination(a.GetRegion()) {
		return invalid
	}
	s := b.stream
	prev := s.Acknowledged[a.Region]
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
	if s.Acknowledged == nil {
		s.Acknowledged = make(map[string]uint64)
	}
	s.Acknowledged[a.Region] = a.Sequence
	through := s.Sequence
	for _, r := range m.regions {
		if r != m.master {
			through = min(through, s.Acknowledged[r])
		}
	}
	for len(s.Pending) > 0 && s.Pending[0].Sequence <= through {
		s.Pending[0] = nil
		s.Pending = s.Pending[1:]
	}
	return nil
}

// A single write may evict keys in different buckets. Reserve every affected
// stream before mutating the shared LRU, including space for delayed ACKs.
func (m *machine) admit(events []*spb.Event) error {
	if m.limit > 0 && len(m.regions) > 1 && m.pendingCount != nil && m.pendingCount.Load()+int64(len(events)) > int64(m.limit) {
		return status.Error(codes.ResourceExhausted, "replication outbox is full")
	}
	projected := make(map[uint32]*spb.Stream)
	for _, e := range events {
		id := bucketID(e.Key)
		b, err := m.lookup(id, m.local(e.Key))
		if err != nil {
			return err
		}
		stream := projected[id]
		if stream == nil {
			stream = &spb.Stream{Sequence: b.stream.Sequence, Pending: b.stream.Pending[:len(b.stream.Pending):len(b.stream.Pending)]}
		}
		e.Sequence = stream.Sequence + 1
		e.StreamId = m.streamID(id)
		if e.Sequence == 0 || len(m.regions) > 1 && m.outboxSize(stream, e) > outboxBytes {
			return status.Error(codes.ResourceExhausted, "bucket outbox full or sequence exhausted")
		}
		if len(events) > 1 {
			stream.Sequence = e.Sequence
			stream.Pending = append(stream.Pending, e)
			projected[id] = stream
		}
	}
	return nil
}
