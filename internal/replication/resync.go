package replication

import (
	"math"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type syncPhase uint8

const (
	streaming syncPhase = iota
	needsSnapshot
	sendingSnapshot
	catchingUp
)

type targetSync struct {
	Phase      syncPhase
	Generation uint64
	Cut        uint64
	ReadyAt    uint64
	ReadPaused bool
}

func (s *State) ReadPaused(target string) bool   { return s.data.Sync[target].ReadPaused }
func (s *State) Generation(target string) uint64 { return s.data.Sync[target].Generation }

func (s *State) NeedsSnapshot(target string) bool {
	phase := s.data.Sync[target].Phase
	return phase == needsSnapshot || phase == sendingSnapshot
}

func (s *State) SnapshotPinned(target string, generation uint64) bool {
	progress := s.data.Sync[target]
	return progress.Phase == sendingSnapshot && progress.Generation == generation
}

func (s *State) retentionCursor(target string, ack uint64) (uint64, bool) {
	switch progress := s.data.Sync[target]; progress.Phase {
	case needsSnapshot:
		return 0, false
	case sendingSnapshot:
		return progress.Cut, true
	default:
		return ack, true
	}
}

func (s *State) retainedThrough() uint64 {
	through := s.data.NextID
	for target, ack := range s.data.AckedIDs {
		if cursor, keep := s.retentionCursor(target, ack); keep {
			through = min(through, cursor)
		}
	}
	return through
}

func (s *State) pruneOutbox() {
	if len(s.data.Outbox) == 0 {
		return
	}
	discard := s.retainedThrough() - (s.data.Outbox[0].ID - 1)
	if discard == 0 {
		return
	}
	s.outboxBase = s.data.Outbox[discard-1].endOffset
	clear(s.data.Outbox[:discard])
	s.data.Outbox = s.data.Outbox[discard:]
	if len(s.data.Outbox) == 0 {
		s.outboxBase = 0
	}
}

func (s *State) outboxExceedsByteLimit(cursor uint64) bool {
	n := len(s.data.Outbox)
	if n == 0 || cursor == s.data.NextID {
		return false
	}
	offset := s.outboxBase
	if first := s.data.Outbox[0].ID; cursor >= first {
		offset = s.data.Outbox[cursor-first].endOffset
	}
	// Each entry's offset includes a separator. For a nonempty array the two
	// brackets and one fewer separator add one byte to the offset difference.
	size := s.data.Outbox[n-1].endOffset - offset + 1
	return size > uint64(s.data.Identity.Config.OutboxBytesLimit)
}

// Both outbox limits apply to normal delivery and the tail after a snapshot.
func (s *State) updateLag() {
	cfg := s.data.Identity.Config
	next := s.data.NextID
	for target, ack := range s.data.AckedIDs {
		cursor, keep := s.retentionCursor(target, ack)
		if !keep {
			continue
		}
		previous := s.data.Sync[target]
		progress := previous
		// Legacy references read the live store, so they cannot safely precede a newer mutation.
		outbox := s.data.Outbox
		staleLegacy := len(outbox) > 0 && cursor < next &&
			outbox[cursor+1-outbox[0].ID].Mutation == pb.Mutation_MUTATION_UNSPECIFIED &&
			outbox[len(outbox)-1].Mutation != pb.Mutation_MUTATION_UNSPECIFIED
		if staleLegacy || next-cursor > uint64(cfg.OutboxLimit) || s.outboxExceedsByteLimit(cursor) {
			progress.Phase, progress.ReadPaused = needsSnapshot, true
		}
		if next-ack >= uint64(cfg.ReadLagLimit) {
			progress.ReadPaused = true
		}
		if progress != previous {
			s.data.Sync[target] = progress
		}
	}
}

func (s *State) BeginResync(target string, previousGeneration uint64) (*pb.ResyncPoint, error) {
	target, _, err := s.targetCursor(target)
	if err != nil {
		return nil, err
	}
	progress := s.data.Sync[target]
	if !s.NeedsSnapshot(target) || progress.Generation != previousGeneration {
		return nil, status.Error(codes.FailedPrecondition, "replica no longer needs this snapshot")
	}
	if progress.Generation == math.MaxUint64 {
		return nil, status.Error(codes.ResourceExhausted, "snapshot generations exhausted")
	}
	progress.Generation++
	progress.Phase, progress.Cut = sendingSnapshot, s.data.NextID
	s.data.Sync[target] = progress
	s.pruneOutbox()
	return &pb.ResyncPoint{Generation: progress.Generation, Position: progress.Cut}, nil
}

func (s *State) ConfirmSnapshot(target string, point *pb.ResyncPoint) error {
	progress, ok := s.data.Sync[target]
	if !ok || point.GetGeneration() == 0 || point.GetGeneration() != progress.Generation ||
		point.GetPosition() != progress.Cut || progress.Phase == needsSnapshot {
		return status.Error(codes.FailedPrecondition, "snapshot pin expired or belongs to a different attempt")
	}
	if progress.Phase == sendingSnapshot {
		s.data.AckedIDs[target] = progress.Cut
		progress.Phase, progress.ReadyAt = catchingUp, s.data.NextID
		s.data.Sync[target] = progress
		s.advanceReadiness(target)
		s.pruneOutbox()
	}
	return nil
}

func (s *State) advanceReadiness(target string) {
	progress := s.data.Sync[target]
	ack := s.data.AckedIDs[target]
	if progress.Phase == catchingUp && ack >= progress.ReadyAt {
		progress.Phase = streaming
		if s.data.NextID-ack < uint64(s.data.Identity.Config.ReadLagLimit) {
			progress.ReadPaused = false
		}
	}
	if progress.Phase == streaming && ack == s.data.NextID {
		progress.ReadPaused = false
	}
	s.data.Sync[target] = progress
}

func (s *State) SnapshotDestination(req *pb.InstallSnapshotRequest) (string, error) {
	id := s.data.Identity
	if id.Config.SourceRegion == "" || req.GetSourceRegion() != id.Config.SourceRegion ||
		req.GetSourceGroupId() != id.Config.SourceGroupID || req.GetTargetRegion() != id.Region ||
		req.GetShardId() != id.ShardID ||
		(req.GetPhase() != pb.SnapshotPhase_SNAPSHOT_PHASE_PROBE && req.GetTargetGroupId() != id.GroupID) {
		return "", status.Error(codes.FailedPrecondition, "snapshot source, destination group or shard mismatch")
	}
	return id.GroupID, nil
}

func (s *State) InstalledSnapshot(point *pb.ResyncPoint) bool {
	return point.GetGeneration() == s.data.AppliedGeneration && point.GetPosition() == s.data.InstalledCut
}

func (s *State) CheckSnapshotPoint(point *pb.ResyncPoint) error {
	if point.GetGeneration() <= max(s.data.AppliedGeneration, s.data.AbortedGeneration) || point.GetPosition() < s.data.AppliedID {
		return status.Error(codes.FailedPrecondition, "snapshot precedes the applied replica state")
	}
	return nil
}

func (s *State) AbortSnapshot(generation uint64) { s.data.AbortedGeneration = generation }

func (s *State) SetSnapshotPoint(point *pb.ResyncPoint) {
	s.data.AppliedGeneration = point.Generation
	s.data.AppliedID, s.data.InstalledCut = point.Position, point.Position
}
