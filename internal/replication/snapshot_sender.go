package replication

import (
	"bufio"
	"context"
	"crypto/sha256"
	"hash"
	"io"
	"time"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type snapshotSource interface {
	PrepareSnapshot(context.Context, string, uint64) (*pb.ResyncPoint, func(context.Context, io.Writer) error, error)
	ConfirmSnapshot(context.Context, string, *pb.ResyncPoint) error
}

const snapshotChunkBytes = 1 << 20

func (s *Sender) resync(ctx context.Context, clients []pb.ReplicationServiceClient, previousGeneration uint64) error {
	source, ok := s.source.(snapshotSource)
	if !ok {
		return status.Error(codes.FailedPrecondition, "snapshot source unavailable")
	}
	req := &pb.InstallSnapshotRequest{
		SourceRegion: s.sourceRegion, SourceGroupId: s.streamID, TargetRegion: s.targetRegion,
		ShardId: s.shardID, Phase: pb.SnapshotPhase_SNAPSHOT_PHASE_PROBE,
	}
	for _, client := range clients {
		probe, cancel := context.WithTimeout(ctx, time.Second)
		reply, err := client.InstallSnapshot(probe, req)
		cancel()
		if err != nil || reply.GetTargetGroupId() == "" {
			continue
		}
		group := reply.TargetGroupId
		point, encode, err := source.PrepareSnapshot(ctx, s.targetRegion, previousGeneration)
		if err != nil {
			return err
		}
		req.TargetGroupId, req.Point = group, point
		send := func(phase pb.SnapshotPhase, offset uint64, data, digest []byte) error {
			if phase != pb.SnapshotPhase_SNAPSHOT_PHASE_ABORT && !s.active() {
				return status.Error(codes.Unavailable, "source is no longer leader")
			}
			req.Phase, req.Offset, req.Data, req.Sha256 = phase, offset, data, digest
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := client.InstallSnapshot(attempt, req)
			return err
		}
		if err := send(pb.SnapshotPhase_SNAPSHOT_PHASE_BEGIN, 0, nil, nil); err != nil {
			return err
		}
		installed := false
		defer func() {
			if !installed {
				_ = send(pb.SnapshotPhase_SNAPSHOT_PHASE_ABORT, 0, nil, nil)
			}
		}()
		w := &snapshotWriter{send: send, hash: sha256.New()}
		buffer := bufio.NewWriterSize(w, snapshotChunkBytes)
		if err := encode(ctx, buffer); err != nil {
			return err
		}
		if err := buffer.Flush(); err != nil {
			return err
		}
		if err := send(pb.SnapshotPhase_SNAPSHOT_PHASE_COMMIT, w.offset, nil, w.hash.Sum(nil)); err != nil {
			return err
		}
		installed = true
		return source.ConfirmSnapshot(ctx, s.targetRegion, point)
	}
	return status.Error(codes.Unavailable, "no target leader ready for snapshot transfer")
}

type snapshotWriter struct {
	send   func(pb.SnapshotPhase, uint64, []byte, []byte) error
	hash   hash.Hash
	offset uint64
}

func (w *snapshotWriter) Write(data []byte) (int, error) {
	written := 0
	for len(data) > 0 {
		size := min(len(data), snapshotChunkBytes)
		if err := w.send(pb.SnapshotPhase_SNAPSHOT_PHASE_CHUNK, w.offset, data[:size], nil); err != nil {
			return written, err
		}
		_, _ = w.hash.Write(data[:size])
		w.offset += uint64(size)
		written += size
		data = data[size:]
	}
	return written, nil
}
