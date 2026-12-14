package ttl

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/shardraft"
)

const (
	MaxBatchSize         = 1000
	DefaultBatchInterval = 100 * time.Millisecond
	DefaultBatchTimeout  = time.Second
)

type Raft interface {
	Status() shardraft.Status
	TouchBatch(context.Context, *spb.TouchBatchRequest) (*spb.TouchBatchResponse, error)
}

type BatcherOptions struct {
	NodeID  string
	Region  string
	GroupID string
	ShardID uint32
	TTL     time.Duration

	Buffer *Buffer
	Raft   Raft

	ResolveTarget   func() (Target, bool)
	CanApplyLocally func() bool

	Logger *slog.Logger
}

type Batcher struct {
	opts BatcherOptions
}

func NewBatcher(opts BatcherOptions) (*Batcher, error) {
	if opts.NodeID == "" || opts.Region == "" || opts.GroupID == "" {
		return nil, fmt.Errorf("ttl: node, region and group IDs are required")
	}
	if opts.TTL < 0 {
		return nil, fmt.Errorf("ttl: TTL must be nonnegative")
	}
	if opts.Buffer == nil || opts.Raft == nil ||
		opts.ResolveTarget == nil || opts.CanApplyLocally == nil {
		return nil, fmt.Errorf("ttl: buffer, Raft and topology callbacks are required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Batcher{opts: opts}, nil
}

func (b *Batcher) Run(ctx context.Context) {
	ticker := time.NewTicker(DefaultBatchInterval)
	defer ticker.Stop()

	sender := NewSender()
	defer sender.Close()

	var pending *spb.ReportReadsRequest
	var deadline int64

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		st := b.opts.Raft.Status()
		if !st.Running || !st.Ready || !st.Member || st.IsLearner {
			continue
		}

		target, ok := b.opts.ResolveTarget()
		if !ok {
			continue
		}

		if pending != nil &&
			(pending.TargetRegion != target.Region ||
				pending.TargetGroupId != target.GroupID) {
			b.opts.Logger.Warn("discarding read batch for outdated target")
			pending = nil
			deadline = 0
		}

		if pending == nil {
			events := b.opts.Buffer.Drain(MaxBatchSize)
			if len(events) == 0 {
				continue
			}

			pending = &spb.ReportReadsRequest{
				SourceRegion:  b.opts.Region,
				SourceGroupId: b.opts.GroupID,
				SourceNodeId:  b.opts.NodeID,
				TargetRegion:  target.Region,
				TargetGroupId: target.GroupID,
				ShardId:       b.opts.ShardID,
				BatchId:       rand.Text(),
				Touches:       make([]*spb.KeyTouch, 0, len(events)),
			}

			for _, event := range events {
				pending.Touches = append(pending.Touches, &spb.KeyTouch{
					Key:         event.Key,
					ObservedRev: event.ObservedRev,
				})
			}
			deadline = 0
		}

		var err error

		if b.opts.TTL > 0 && b.opts.CanApplyLocally() {
			if deadline == 0 {
				deadline = time.Now().Add(b.opts.TTL).UnixMilli()
			}

			attempt, cancel := context.WithTimeout(ctx, DefaultBatchTimeout)
			_, err = b.opts.Raft.TouchBatch(attempt, &spb.TouchBatchRequest{
				Touches:         pending.Touches,
				ExpiresAtUnixMs: deadline,
			})
			cancel()
		} else {
			_, err = sender.Send(ctx, target, pending)
		}

		if err != nil {
			if ctx.Err() != nil {
				return
			}
			b.opts.Logger.Debug(
				"read batch delivery failed",
				"batch_id", pending.BatchId,
				"error", err,
			)
			continue
		}

		pending = nil
		deadline = 0
	}
}
