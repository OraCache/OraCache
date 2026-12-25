package node

import (
	"cmp"
	"slices"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (m *StateMachine) ReadOutbox(req *pb.ReadOutboxRequest) (*pb.ReadOutboxResponse, error) {
	entry, err := m.replication.Peek(req.GetTargetRegion())
	if err != nil {
		return nil, err
	}
	if entry != nil && entry.Mutation == pb.Mutation_MUTATION_UNSPECIFIED {
		// Old checkpoints held a key reference, so only those entries read the store.
		versions, maxVersion := m.s.VersionState(entry.Key)
		entry.MaxVersion = maxVersion
		slices.SortFunc(versions, func(first, second store.Version) int { return cmp.Compare(first.Rev, second.Rev) })
		for _, v := range versions {
			entry.Versions = append(entry.Versions, &pb.Version{Rev: v.Rev, Data: v.Data, Version: v.Timestamp})
		}
	}
	return &pb.ReadOutboxResponse{Entry: entry, Generation: m.replication.Generation(req.GetTargetRegion()),
		NeedsSnapshot: m.replication.NeedsSnapshot(req.GetTargetRegion())}, nil
}

func (m *StateMachine) AckOutbox(req *pb.AckOutboxRequest) (*pb.AckOutboxResponse, error) {
	if err := m.replication.Acknowledge(req.GetTargetRegion(), req.GetId(), req.GetGeneration()); err != nil {
		return nil, err
	}
	m.updateOutboxMetrics()
	return &pb.AckOutboxResponse{}, nil
}

func (m *StateMachine) updateOutboxMetrics() {
	for target, pending := range m.outboxPending {
		pending.Store(m.replication.Pending(target))
		paused := m.replication.ReadPaused(target)
		if m.readPaused[target].Swap(paused) != paused {
			select {
			case m.readChanged <- struct{}{}:
			default:
			}
		}
	}
	m.snapshotMu.Lock()
	for target, snapshot := range m.snapshots {
		if !m.replication.SnapshotPinned(target, snapshot.generation) {
			delete(m.snapshots, target)
		}
	}
	m.snapshotMu.Unlock()
}

func (m *StateMachine) Replicate(req *pb.ReplicateRequest) (*pb.ReplicateResponse, error) {
	if m.importing != nil {
		return nil, status.Error(codes.FailedPrecondition, "replica is installing a replication snapshot")
	}
	return m.replication.Apply(req, func(entry *pb.Entry) error {
		switch entry.Mutation {
		case pb.Mutation_MUTATION_PUT:
			if len(entry.Versions) != 1 || entry.Versions[0] == nil || entry.DeleteRev != 0 {
				return status.Error(codes.InvalidArgument, "replicated put must carry one version")
			}
			v := entry.Versions[0]
			if err := m.s.PutReplicated(entry.Key, store.Version{Rev: v.Rev, Data: v.Data, Timestamp: v.Version}); err != nil {
				return status.Error(codes.InvalidArgument, err.Error())
			}
			return nil
		case pb.Mutation_MUTATION_DELETE:
			if len(entry.Versions) != 0 {
				return status.Error(codes.InvalidArgument, "replicated delete cannot carry versions")
			}
			m.s.Delete(entry.Key, entry.DeleteRev)
			return nil
		case pb.Mutation_MUTATION_UNSPECIFIED:
			return m.applyLegacyReplacement(entry)
		default:
			return status.Error(codes.InvalidArgument, "unknown replication mutation")
		}
	})
}

func (m *StateMachine) applyLegacyReplacement(entry *pb.Entry) error {
	versions := make([]store.Version, 0, len(entry.Versions))
	for _, v := range entry.Versions {
		if v == nil {
			return status.Error(codes.InvalidArgument, "nil version")
		}
		versions = append(versions, store.Version{Rev: v.Rev, Data: v.Data, Timestamp: v.Version})
	}
	if err := m.s.ReplaceVersionState(entry.Key, versions, entry.MaxVersion); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}
