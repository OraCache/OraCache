package sharding

import (
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	imageBytes   = 15 << 20
	journalBytes = 512 << 10
	batchBytes   = 64 << 10
	finalBytes   = 32 << 10
)

var (
	expired = status.Error(codes.ResourceExhausted, "export journal exhausted")
	behind  = status.Error(codes.FailedPrecondition, "tail above cutover budget")
	fenced  = status.Error(codes.FailedPrecondition, "unexpected transfer or phase")
)

func (m *machine) recordEvents(id uint32, events ...*spb.Event) {
	if m.export != nil && m.transfer.Bucket == id {
		m.record(id, &spb.Change{Effect: &spb.Change_Batch{Batch: &spb.EventBatch{Events: events}}})
	}
}

// Recording and changing the live bucket happen in one Raft apply. If the
// budget runs out before sealing, only the attempt is lost. No write is lost.
func (m *machine) record(id uint32, change *spb.Change) {
	if m.export == nil || m.transfer.Bucket != id {
		return
	}
	m.export.Changes = append(m.export.Changes, change)
	if proto.Size(&spb.Journal{Changes: m.export.Changes}) > journalBytes {
		m.finish(spb.Control_RESUME)
	}
}

func (m *machine) finish(step spb.Control_Step) {
	s := &m.slots[m.transfer.Bucket]
	s.last, s.step = m.transfer.Id, step
	m.transfer, m.export, m.staging = nil, nil, nil
	m.applied, m.ready = 0, false
}

func (m *machine) tail(t *spb.Transfer) (*spb.Result, error) {
	if t == nil || t.Bucket >= count {
		return nil, invalid
	}
	s := &m.slots[t.Bucket]
	if s.last == t.Id && s.step == spb.Control_RESUME {
		return nil, expired
	}
	if m.export == nil || !proto.Equal(t, m.transfer) {
		return nil, fenced
	}
	out := &spb.Journal{Position: m.export.Position}
	size := 0
	for _, c := range m.export.Changes {
		// A single large effect is indivisible and still bounded by journalBytes.
		size += proto.Size(c) + 6
		if size > batchBytes && len(out.Changes) > 0 {
			break
		}
		out.Changes = append(out.Changes, c)
	}
	out.Sealed = m.export.Sealed && len(out.Changes) == len(m.export.Changes)
	end := m.export.Position + uint64(len(m.export.Changes))
	return &spb.Result{Journal: proto.Clone(out).(*spb.Journal), Position: end}, nil
}

func (m *machine) control(c *spb.Control) (*spb.Result, error) {
	t := c.Transfer
	if t.GetId() == 0 || t.Bucket >= count || t.From.GetEpoch() == 0 || t.To.GetEpoch() == 0 ||
		t.To.Epoch != t.From.Epoch+1 || t.From.GroupId == t.To.GroupId || t.From.ShardId == t.To.ShardId {
		return nil, invalid
	}
	s := &m.slots[t.Bucket]
	source := m.owns(t.From)
	if !source && !m.owns(t.To) {
		return nil, stale
	}
	if t.Id <= s.last {
		if t.Id == s.last && c.Step == s.step {
			return &spb.Result{}, nil
		}
		if t.Id == s.last && s.step == spb.Control_RESUME {
			return nil, expired
		}
		return nil, fenced
	}
	if m.transfer != nil && !proto.Equal(t, m.transfer) {
		return nil, fenced
	}
	if source {
		if s.live == nil || s.epoch != t.From.Epoch {
			return nil, stale
		}
		return m.source(c, s)
	}
	if s.live != nil || t.To.Epoch <= s.epoch {
		return nil, stale
	}
	return m.destinationStep(c, s)
}

func (m *machine) source(c *spb.Control, s *slot) (*spb.Result, error) {
	if c.Step == spb.Control_BEGIN && m.export == nil {
		part := &bucket{data: s.live.data.Subset(func(key string) bool { return bucketID(key) == c.Transfer.Bucket }), stream: s.live.stream}
		img, err := part.image()
		if err != nil {
			return nil, err
		}
		if proto.Size(img) > imageBytes {
			return nil, status.Error(codes.ResourceExhausted, "bucket image exceeds transfer limit")
		}
		m.transfer, m.export = c.Transfer, &spb.Journal{Snapshot: img}
	}
	j := m.export
	if j == nil && c.Step == spb.Control_RESUME {
		// A lost BEGIN response leaves CP unsure whether export started.
		// Fence a late BEGIN even when the source has nothing to resume.
		s.last, s.step = c.Transfer.Id, c.Step
		return &spb.Result{}, nil
	}
	if j == nil {
		return nil, fenced
	}
	switch c.Step {
	case spb.Control_BEGIN:
		if j.Position != 0 || j.Sealed {
			return nil, fenced
		}
		return &spb.Result{Journal: &spb.Journal{Snapshot: proto.Clone(j.Snapshot).(*spb.Image)}}, nil
	case spb.Control_TRIM:
		if j.Sealed || c.Position > j.Position+uint64(len(j.Changes)) {
			return nil, fenced
		}
		if c.Position > j.Position {
			n := c.Position - j.Position
			clear(j.Changes[:n])
			j.Changes, j.Position = j.Changes[n:], c.Position
		}
	case spb.Control_SEAL:
		if !fitsFinalImport(c.Transfer, j) {
			return nil, behind
		}
		j.Sealed = true
		return m.tail(c.Transfer)
	case spb.Control_RESUME:
		m.finish(c.Step)
	case spb.Control_CLEANUP:
		if !j.Sealed {
			return nil, fenced
		}
		m.pendingDelta(-len(s.live.stream.Pending))
		s.live.data.RemoveSubset(func(key string) bool { return bucketID(key) == c.Transfer.Bucket })
		s.live = nil
		m.finish(c.Step)
	default:
		return nil, fenced
	}
	return &spb.Result{}, nil
}

func (m *machine) destinationStep(c *spb.Control, s *slot) (*spb.Result, error) {
	switch c.Step {
	case spb.Control_DISCARD:
		_ = m.data.ReserveImport(nil)
		// Fence in-flight imports even if the snapshot has not arrived yet.
		s.last, s.step = c.Transfer.Id, c.Step
		m.transfer, m.staging, m.applied, m.ready = nil, nil, 0, false
	case spb.Control_IMPORT:
		j := c.Journal
		if j == nil {
			return nil, invalid
		}
		if j.Snapshot != nil {
			// This is an RPC limit. Staging can grow past it during catch-up
			// and must still round-trip through a Raft checkpoint.
			if j.Position != 0 || j.Sealed || len(j.Changes) != 0 || proto.Size(j.Snapshot) > imageBytes {
				return nil, invalid
			}
			if m.staging == nil {
				b, err := m.restoreImage(c.Transfer.Bucket, j.Snapshot)
				if err != nil {
					return nil, status.Error(codes.InvalidArgument, err.Error())
				}
				m.transfer, m.staging = c.Transfer, b
			}
		} else if err := m.importTail(j); err != nil {
			return nil, err
		}
		return &spb.Result{Position: m.applied}, nil
	case spb.Control_ACTIVATE:
		if !m.ready || m.staging == nil {
			return nil, fenced
		}
		m.data.ActivateImport(m.staging.data)
		m.staging.data = m.data
		m.pendingDelta(len(m.staging.stream.Pending))
		s.live, s.epoch = m.staging, c.Transfer.To.Epoch
		m.revision = max(m.revision, s.live.data.Revision())
		m.finish(c.Step)
	default:
		return nil, fenced
	}
	return &spb.Result{}, nil
}

func (m *machine) importTail(j *spb.Journal) error {
	if m.staging == nil || j.Position > m.applied || proto.Size(j) > journalBytes+64 {
		return fenced
	}
	id := m.transfer.Bucket
	for i, change := range j.Changes {
		if j.Position+uint64(i) < m.applied {
			continue
		}
		if m.ready {
			return fenced
		}
		if a := change.GetAck(); a != nil {
			if a.Bucket != id {
				return invalid
			}
			if err := m.ack(m.staging, a); err != nil {
				return err
			}
		} else if _, err := m.replay(m.staging, id, change.GetBatch()); err != nil {
			return err
		}
		m.applied++
	}
	if j.Sealed {
		if m.applied != j.Position+uint64(len(j.Changes)) {
			return fenced
		}
		if err := m.data.ReserveImport(m.staging.data); err != nil {
			return status.Error(codes.ResourceExhausted, err.Error())
		}
		m.ready = true
	}
	return nil
}
