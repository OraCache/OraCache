package replication

import (
	"context"
	"io"
	"testing"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type testSnapshotSource struct {
	testSource
	pinned   bool
	prepares int
	confirms int
}

func (s *testSnapshotSource) PrepareSnapshot(_ context.Context, _ string, previousGeneration uint64) (*pb.ResyncPoint, func(context.Context, io.Writer) error, error) {
	s.prepares++
	return &pb.ResyncPoint{Generation: previousGeneration + 1, Position: 10}, func(_ context.Context, w io.Writer) error {
		_, err := io.WriteString(w, "checkpoint")
		return err
	}, nil
}

func (s *testSnapshotSource) ConfirmSnapshot(context.Context, string, *pb.ResyncPoint) error {
	s.confirms++
	return nil
}

func (s *testSnapshotSource) SnapshotPinned(string, uint64) bool { return s.pinned }

type testSnapshotClient struct {
	pb.ReplicationServiceClient
	install func(*pb.InstallSnapshotRequest) error
}

func (c testSnapshotClient) InstallSnapshot(_ context.Context, req *pb.InstallSnapshotRequest, _ ...grpc.CallOption) (*pb.InstallSnapshotResponse, error) {
	if err := c.install(req); err != nil {
		return nil, err
	}
	return &pb.InstallSnapshotResponse{TargetGroupId: "b/0/1"}, nil
}

func TestSnapshotRetriesTheSameRequestAfterTimeout(t *testing.T) {
	for _, lostPhase := range []pb.SnapshotPhase{
		pb.SnapshotPhase_SNAPSHOT_PHASE_BEGIN, pb.SnapshotPhase_SNAPSHOT_PHASE_CHUNK, pb.SnapshotPhase_SNAPSHOT_PHASE_COMMIT,
	} {
		t.Run(lostPhase.String(), func(t *testing.T) {
			source := &testSnapshotSource{pinned: true}
			sender := &Sender{source: source, sourceRegion: "a", targetRegion: "b", streamID: "a/0/1"}
			var timedOut *pb.InstallSnapshotRequest
			retries := 0
			client := testSnapshotClient{install: func(req *pb.InstallSnapshotRequest) error {
				if req.GetPhase() != lostPhase {
					return nil
				}
				if timedOut == nil {
					timedOut = proto.CloneOf(req)
					return status.Error(codes.DeadlineExceeded, "response lost")
				}
				if !proto.Equal(timedOut, req) {
					t.Fatalf("snapshot retry changed the request: got %v, want %v", req, timedOut)
				}
				retries++
				return nil
			}}
			if err := sender.resync(t.Context(), []pb.ReplicationServiceClient{client}, 7); err != nil {
				t.Fatal(err)
			}
			if source.prepares != 1 || source.confirms != 1 || retries != 1 {
				t.Fatalf("prepared %d times, confirmed %d times, retried %d times", source.prepares, source.confirms, retries)
			}
		})
	}
}

func TestSnapshotRetriesCommitAtAnotherReplicaAfterLeaderChange(t *testing.T) {
	source := &testSnapshotSource{pinned: true}
	sender := &Sender{source: source, sourceRegion: "a", targetRegion: "b", streamID: "a/0/1"}
	var previousCommit *pb.InstallSnapshotRequest
	oldLeader := testSnapshotClient{install: func(req *pb.InstallSnapshotRequest) error {
		if req.GetPhase() == pb.SnapshotPhase_SNAPSHOT_PHASE_COMMIT {
			previousCommit = proto.CloneOf(req)
			return &shardraft.NotLeaderError{LeaderID: 2, Term: 8}
		}
		return nil
	}}
	newLeader := testSnapshotClient{install: func(req *pb.InstallSnapshotRequest) error {
		if !proto.Equal(previousCommit, req) {
			t.Fatalf("new leader received a different request: %v", req)
		}
		return nil
	}}
	if err := sender.resync(t.Context(), []pb.ReplicationServiceClient{oldLeader, newLeader}, 7); err != nil {
		t.Fatal(err)
	}
	if previousCommit == nil || source.prepares != 1 || source.confirms != 1 {
		t.Fatal("snapshot must be committed without preparing it again")
	}
}

func TestSnapshotTimeoutStopsRetryingWhenPinExpires(t *testing.T) {
	source := &testSnapshotSource{pinned: true}
	sender := &Sender{source: source, sourceRegion: "a", targetRegion: "b", streamID: "a/0/1"}
	commits, aborts := 0, 0
	client := testSnapshotClient{install: func(req *pb.InstallSnapshotRequest) error {
		switch req.GetPhase() {
		case pb.SnapshotPhase_SNAPSHOT_PHASE_COMMIT:
			commits++
			source.pinned = false
			return status.Error(codes.DeadlineExceeded, "response lost")
		case pb.SnapshotPhase_SNAPSHOT_PHASE_ABORT:
			aborts++
		}
		return nil
	}}
	err := sender.resync(t.Context(), []pb.ReplicationServiceClient{client}, 7)
	if status.Code(err) != codes.FailedPrecondition || commits != 1 || source.confirms != 0 || aborts != 1 {
		t.Fatalf("expired snapshot: %v, commits %d, confirms %d, aborts %d", err, commits, source.confirms, aborts)
	}
}
