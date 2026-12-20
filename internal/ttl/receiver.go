package ttl

import (
	"context"
	"fmt"
	"sync"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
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

type ReceiverOptions struct {
	Region  string
	GroupID string
	ShardID uint32

	Buffer         *Buffer
	BucketRouting  bool
	CanAccept      func() bool
	ValidateSource func(*spb.ReportReadsRequest) error
}

type Receiver struct {
	spb.UnimplementedReadBatchServiceServer

	opts ReceiverOptions

	mu    sync.Mutex
	seen  map[readBatchID]uint32
	order []readBatchID
	next  int
}

func NewReceiver(opts ReceiverOptions) (*Receiver, error) {
	if opts.Region == "" || opts.GroupID == "" {
		return nil, fmt.Errorf("ttl: receiver region and group IDs are required")
	}
	if opts.Buffer == nil || opts.CanAccept == nil || opts.ValidateSource == nil {
		return nil, fmt.Errorf("ttl: receiver buffer and validation callbacks are required")
	}
	return &Receiver{
		opts: opts,
		seen: make(map[readBatchID]uint32),
	}, nil
}

func (s *Receiver) ReportReads(ctx context.Context, r *spb.ReportReadsRequest) (*spb.ReportReadsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	if r == nil || r.SourceRegion == "" ||
		r.SourceGroupId == "" || r.SourceNodeId == "" ||
		r.BatchId == "" || len(r.BatchId) > 128 ||
		len(r.Touches) == 0 || len(r.Touches) > MaxBatchSize {
		return nil, status.Error(codes.InvalidArgument, "invalid read report")
	}

	if r.TargetRegion != s.opts.Region ||
		r.TargetGroupId != s.opts.GroupID ||
		r.ShardId != s.opts.ShardID && (!s.opts.BucketRouting || r.SourceRegion == s.opts.Region) {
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

	if !s.opts.CanAccept() {
		return nil, status.Error(
			codes.FailedPrecondition,
			"read reports require a ready master-region leader",
		)
	}

	if err := s.opts.ValidateSource(r); err != nil {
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

	events := make([]ReadEvent, 0, len(r.Touches))
	for _, touch := range r.Touches {
		events = append(events, ReadEvent{Key: touch.Key, ObservedRev: touch.ObservedRev})
	}
	if !s.opts.Buffer.RecordBatch(events) {
		return nil, status.Error(codes.ResourceExhausted, "read buffer cannot accept the whole batch")
	}
	accepted := uint32(len(r.Touches))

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
