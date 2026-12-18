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

// Include protobuf tags and length prefixes. Each event is immutable after
// admission, so the encoded sizes of the repeated fields are additive.
func pendingSize(events ...*spb.Event) int {
	return proto.Size(&spb.Stream{Pending: events})
}

// Until the slowest region catches up, ACKs may grow every cursor without
// freeing any events. Bound them by the new sequence, including varint growth.
func (m *machine) streamHeaderSize(s *spb.Stream, seq uint64) int {
	cursors := make(map[string]uint64, len(m.regions))
	for _, region := range m.regions {
		if region != m.master {
			cursors[region] = seq
		}
	}
	return len(s.ProtoReflect().GetUnknown()) + proto.Size(&spb.Stream{Sequence: seq, Acknowledged: cursors})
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
		b.pendingBytes -= pendingSize(s.Pending[0])
		s.Pending[0] = nil
		s.Pending = s.Pending[1:]
	}
	return nil
}

// A single write may evict keys in different buckets. Reserve every affected
// stream before mutating the shared LRU, including space for delayed ACKs.
func (m *machine) admit(events []*spb.Event) error {
	required := len(events)
	if m.ready {
		required += len(m.staging.stream.Pending)
	}
	full := false
	if m.limit > 0 && len(m.regions) > 1 && m.pendingCount != nil {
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
		if len(m.regions) > 1 {
			p.bytes += pendingSize(e)
		}
		projected[id] = p
	}
	if len(m.regions) > 1 {
		for id, p := range projected {
			b := m.slots[id].live
			size := p.bytes + m.streamHeaderSize(b.stream, p.sequence)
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
