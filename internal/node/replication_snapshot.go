package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type preparedSnapshot struct {
	generation uint64
	encode     func(context.Context, io.Writer) error
}

type snapshotImport struct {
	Generation uint64
	Position   uint64
	Data       []byte `json:",omitempty"`
}

type replicationSource struct {
	*shardraft.Instance
	machine *StateMachine
}

func (s replicationSource) PrepareSnapshot(ctx context.Context, target string, previousGeneration uint64) (*pb.ResyncPoint, func(context.Context, io.Writer) error, error) {
	point, err := s.BeginResync(ctx, target, previousGeneration)
	if err != nil {
		return nil, nil, err
	}
	s.machine.snapshotMu.RLock()
	snapshot := s.machine.snapshots[target]
	s.machine.snapshotMu.RUnlock()
	if snapshot.generation != point.Generation {
		return nil, nil, status.Error(codes.FailedPrecondition, "snapshot pin expired")
	}
	return point, func(ctx context.Context, w io.Writer) error {
		return snapshot.encode(ctx, pinnedSnapshotWriter{Writer: w, valid: func() bool {
			return s.SnapshotPinned(target, point.Generation)
		}})
	}, nil
}

func (s replicationSource) SnapshotPinned(target string, generation uint64) bool {
	s.machine.snapshotMu.RLock()
	defer s.machine.snapshotMu.RUnlock()
	return s.machine.snapshots[target].generation == generation
}

type pinnedSnapshotWriter struct {
	io.Writer
	valid func() bool
}

func (w pinnedSnapshotWriter) Write(p []byte) (int, error) {
	if !w.valid() {
		return 0, status.Error(codes.FailedPrecondition, "snapshot pin expired")
	}
	return w.Writer.Write(p)
}

func (m *StateMachine) BeginResync(req *pb.BeginResyncRequest) (*pb.ResyncPoint, error) {
	point, err := m.replication.BeginResync(req.TargetRegion, req.PreviousGeneration)
	if err != nil {
		return nil, err
	}
	// Freeze the Store on the same apply that pins the outbox after point.Position.
	encode := m.s.CaptureCheckpoint()
	m.snapshotMu.Lock()
	m.snapshots[req.TargetRegion] = preparedSnapshot{generation: point.Generation, encode: encode}
	m.snapshotMu.Unlock()
	m.updateOutboxMetrics()
	return point, nil
}

func (m *StateMachine) ConfirmSnapshot(req *pb.ConfirmSnapshotRequest) (*pb.AckOutboxResponse, error) {
	if err := m.replication.ConfirmSnapshot(req.TargetRegion, req.Point); err != nil {
		return nil, err
	}
	m.updateOutboxMetrics()
	return &pb.AckOutboxResponse{}, nil
}

// Retain the chunks in the local Raft log while receiving a snapshot. At the
// start of a new attempt the empty staging metadata fits in a checkpoint.
func (m *StateMachine) CheckpointBlocked() bool {
	return m.importing != nil && len(m.importing.Data) != 0
}

func (m *StateMachine) InstallSnapshot(req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	group, err := m.replication.SnapshotDestination(req)
	if err != nil {
		return nil, err
	}
	response := &pb.InstallSnapshotResponse{TargetGroupId: group}
	if req.Phase == pb.SnapshotPhase_SNAPSHOT_PHASE_PROBE || m.replication.InstalledSnapshot(req.Point) {
		return response, nil
	}
	if err := m.replication.CheckSnapshotPoint(req.Point); err != nil {
		return nil, err
	}
	stage := m.importing
	if req.Phase == pb.SnapshotPhase_SNAPSHOT_PHASE_BEGIN && (stage == nil || stage.Generation < req.Point.Generation) {
		m.importing = &snapshotImport{Generation: req.Point.Generation, Position: req.Point.Position}
		return response, nil
	}
	if stage == nil || stage.Generation != req.Point.Generation || stage.Position != req.Point.Position {
		return nil, status.Error(codes.FailedPrecondition, "snapshot attempt was superseded or never started")
	}
	switch req.Phase {
	case pb.SnapshotPhase_SNAPSHOT_PHASE_BEGIN:
		return response, nil
	case pb.SnapshotPhase_SNAPSHOT_PHASE_ABORT:
		m.replication.AbortSnapshot(req.Point.Generation)
		m.importing = nil
	case pb.SnapshotPhase_SNAPSHOT_PHASE_CHUNK:
		if req.Offset > uint64(len(stage.Data)) || uint64(len(req.Data)) > m.snapshotLimit-req.Offset {
			return nil, status.Error(codes.InvalidArgument, "invalid snapshot chunk offset or size")
		}
		if req.Offset == uint64(len(stage.Data)) {
			stage.Data = append(stage.Data, req.Data...)
		} else if end := req.Offset + uint64(len(req.Data)); end > uint64(len(stage.Data)) || !bytes.Equal(stage.Data[req.Offset:end], req.Data) {
			return nil, status.Error(codes.InvalidArgument, "snapshot chunk overlaps different data")
		}
	case pb.SnapshotPhase_SNAPSHOT_PHASE_COMMIT:
		digest := sha256.Sum256(stage.Data)
		if req.Offset != uint64(len(stage.Data)) || !bytes.Equal(digest[:], req.Sha256) {
			return nil, status.Error(codes.InvalidArgument, "snapshot checksum or size mismatch")
		}
		if err := m.s.ImportReplicationSnapshot(stage.Data); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid store snapshot: %v", err)
		}
		m.replication.SetSnapshotPoint(req.Point)
		m.importing = nil
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid snapshot phase")
	}
	return response, nil
}
