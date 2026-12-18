package shardraft

import (
	"context"
	pb "github.com/OraCache/oracache/gen/replication/v1"
)

// ReplicationStateMachine is optional. All calls run on the Raft owner loop.
// ReadOutbox uses ReadIndex even when public reads are configured as Local.
type ReplicationStateMachine interface {
	ReadOutbox(*pb.ReadOutboxRequest) (*pb.ReadOutboxResponse, error)
	AckOutbox(*pb.AckOutboxRequest) (*pb.AckOutboxResponse, error)
	Replicate(*pb.ReplicateRequest) (*pb.ReplicateResponse, error)
}

// ReplicationSnapshotStateMachine applies snapshot control commands on the owner loop.
type ReplicationSnapshotStateMachine interface {
	BeginResync(*pb.BeginResyncRequest) (*pb.ResyncPoint, error)
	ConfirmSnapshot(*pb.ConfirmSnapshotRequest) (*pb.AckOutboxResponse, error)
	InstallSnapshot(*pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error)
}

func (n *Instance) ReadOutbox(ctx context.Context, target string) (*pb.ReadOutboxResponse, error) {
	out, err := n.call(ctx, opReadOutbox, &pb.ReadOutboxRequest{TargetRegion: target}, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.ReadOutboxResponse), nil
}

func (n *Instance) AckOutbox(ctx context.Context, target string, id, generation uint64) error {
	_, err := n.call(ctx, opAckOutbox, &pb.AckOutboxRequest{Id: id, TargetRegion: target, Generation: generation}, nil)
	return err
}

func (n *Instance) BeginResync(ctx context.Context, target string, previousGeneration uint64) (*pb.ResyncPoint, error) {
	out, err := n.call(ctx, opBeginResync, &pb.BeginResyncRequest{TargetRegion: target, PreviousGeneration: previousGeneration}, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.ResyncPoint), nil
}

func (n *Instance) ConfirmSnapshot(ctx context.Context, target string, point *pb.ResyncPoint) error {
	_, err := n.call(ctx, opConfirmSnapshot, &pb.ConfirmSnapshotRequest{TargetRegion: target, Point: point}, nil)
	return err
}

func (n *Instance) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	op := opInstallSnapshot
	if req.GetPhase() == pb.SnapshotPhase_SNAPSHOT_PHASE_PROBE {
		op = opProbeSnapshot
	}
	out, err := n.call(ctx, op, req, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.InstallSnapshotResponse), nil
}

func (n *Instance) Replicate(ctx context.Context, req *pb.ReplicateRequest) (*pb.ReplicateResponse, error) {
	out, err := n.call(ctx, opReplicate, req, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.ReplicateResponse), nil
}
