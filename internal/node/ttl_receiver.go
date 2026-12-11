package node

import (
	"context"
	"slices"
	"sync"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxRememberedReadBatches = 4096

type readBatchID struct {
	region string
	group  string
	node   string
	batch  string
}

type readBatchServer struct {
	spb.UnimplementedReadBatchServiceServer

	n     *Node
	mu    sync.Mutex
	seen  map[readBatchID]uint32
	order []readBatchID
	next  int
}

func (s *readBatchServer) ReportReads(ctx context.Context, r *spb.ReportReadsRequest) (*spb.ReportReadsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	if r == nil || r.SourceRegion == "" ||
		r.SourceGroupId == "" || r.SourceNodeId == "" ||
		r.BatchId == "" || len(r.BatchId) > 128 ||
		len(r.Touches) == 0 || len(r.Touches) > maxTTLBatch {
		return nil, status.Error(codes.InvalidArgument, "invalid read report")
	}

	if r.TargetRegion != s.n.cfg.Region ||
		r.TargetGroupId != s.n.cfg.GroupID ||
		r.ShardId != s.n.cfg.ShardID {
		return nil, status.Error(
			codes.FailedPrecondition,
			"read report targets another region, group or shard",
		)
	}

	for _, touch := range r.Touches {
		if touch == nil || touch.Key == "" || touch.ObservedRev == 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid read observation")
		}
	}

	if !s.n.readBatchingActive() {
		return nil, status.Error(
			codes.FailedPrecondition,
			"read reports require a ready master-region leader",
		)
	}

	if err := s.validateSource(r); err != nil {
		return nil, err
	}

	id := readBatchID{
		region: r.SourceRegion,
		group:  r.SourceGroupId,
		node:   r.SourceNodeId,
		batch:  r.BatchId,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if accepted, ok := s.seen[id]; ok {
		return &spb.ReportReadsResponse{Accepted: accepted}, nil
	}

	var accepted uint32
	for _, touch := range r.Touches {
		if s.n.reads.record(touch.Key, touch.ObservedRev) {
			accepted++
		}
	}

	if s.seen == nil {
		s.seen = make(map[readBatchID]uint32)
	}
	s.seen[id] = accepted

	if len(s.order) < maxRememberedReadBatches {
		s.order = append(s.order, id)
	} else {
		delete(s.seen, s.order[s.next])
		s.order[s.next] = id
		s.next = (s.next + 1) % maxRememberedReadBatches
	}

	return &spb.ReportReadsResponse{Accepted: accepted}, nil
}

func (s *readBatchServer) validateSource(r *spb.ReportReadsRequest) error {
	if r.SourceRegion == s.n.cfg.Region {
		if r.SourceGroupId != s.n.cfg.GroupID {
			return status.Error(codes.FailedPrecondition, "source group mismatch")
		}
		for _, member := range s.n.inst.Membership().Members {
			if member.NodeID == r.SourceNodeId && member.Voter {
				return nil
			}
		}
		return status.Error(codes.FailedPrecondition, "source is not a voting member")
	}

	if s.n.agent == nil {
		return status.Error(codes.FailedPrecondition, "remote read reports require CP discovery")
	}
	cfg := s.n.agent.Config()
	if cfg == nil {
		return status.Error(codes.Unavailable, "CP configuration is not available")
	}

	region, ok := cfg.RegionByID(r.SourceRegion)
	if !ok || region.Role != cpconfig.RegionRoleSlave {
		return status.Error(codes.FailedPrecondition, "source region is not a slave")
	}

	source, ok := cfg.NodeByID(r.SourceNodeId)
	if !ok || source.Region != r.SourceRegion {
		return status.Error(codes.FailedPrecondition, "source node region mismatch")
	}

	assignment, ok := cfg.Assignment(r.SourceRegion, r.ShardId)
	if !ok {
		return status.Error(codes.FailedPrecondition, "source shard is not assigned")
	}
	if assignment.GroupID == "" {
		return status.Error(codes.Unavailable, "source group identity is not yet known")
	}
	if assignment.GroupID != r.SourceGroupId ||
		!slices.Contains(assignment.ReplicaNodeIDs, r.SourceNodeId) {
		return status.Error(codes.FailedPrecondition, "source group or placement mismatch")
	}

	return nil
}
