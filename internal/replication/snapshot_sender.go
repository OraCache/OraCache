package replication

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"time"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type snapshotSource interface {
	PrepareSnapshot(context.Context, string, uint64) (*pb.ResyncPoint, func(context.Context, io.Writer) error, error)
	ConfirmSnapshot(context.Context, string, *pb.ResyncPoint) error
	SnapshotPinned(string, uint64) bool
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
	for i, client := range clients {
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
		destination := i
		install := func() error {
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := clients[destination].InstallSnapshot(attempt, req)
			if err != nil {
				destination = (destination + 1) % len(clients)
			}
			return err
		}
		send := func(phase pb.SnapshotPhase, offset uint64, data, digest []byte) error {
			req.Phase, req.Offset, req.Data, req.Sha256 = phase, offset, data, digest
			return s.retrySnapshot(ctx, source, point.Generation, install)
		}
		if err := send(pb.SnapshotPhase_SNAPSHOT_PHASE_BEGIN, 0, nil, nil); err != nil {
			return err
		}
		installed := false
		defer func() {
			if !installed {
				req.Phase, req.Offset, req.Data, req.Sha256 = pb.SnapshotPhase_SNAPSHOT_PHASE_ABORT, 0, nil, nil
				_ = install()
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
		return s.retrySnapshot(ctx, source, point.Generation, func() error {
			return source.ConfirmSnapshot(ctx, s.targetRegion, point)
		})
	}
	return status.Error(codes.Unavailable, "no target leader ready for snapshot transfer")
}

// Snapshot commands are idempotent for a generation and chunk offset.
// Preserve the current request while the source still retains the log tail.
func (s *Sender) retrySnapshot(ctx context.Context, source snapshotSource, generation uint64, call func() error) error {
	for ctx.Err() == nil {
		if !s.active() {
			return status.Error(codes.Unavailable, "source is no longer leader")
		}
		if !source.SnapshotPinned(s.targetRegion, generation) {
			return status.Error(codes.FailedPrecondition, "snapshot pin expired")
		}
		err := call()
		if err == nil || !retryableSnapshotError(err) {
			return err
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	return status.FromContextError(ctx.Err()).Err()
}

func retryableSnapshotError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	st := status.Convert(err)
	switch st.Code() {
	case codes.DeadlineExceeded, codes.Unavailable:
		return true
	case codes.FailedPrecondition:
		for _, detail := range st.Details() {
			if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == "oracache.shardraft" && info.Reason == "NOT_LEADER" {
				return true
			}
		}
	}
	return false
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
