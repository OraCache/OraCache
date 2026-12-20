package ttl

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/protobuf/proto"
)

const (
	MaxBatchSize         = 1000
	DefaultBatchInterval = 100 * time.Millisecond
	DefaultBatchTimeout  = time.Second
)

type Raft interface {
	Status() shardraft.Status
	MaxRequestBytes() int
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

	// The master and secondary may temporarily serve a key on different shards.
	Owner           func(key string) uint32
	ResolveTarget   func(shard uint32) (Target, bool)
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
	if opts.Raft.MaxRequestBytes() <= 0 {
		return nil, fmt.Errorf("ttl: Raft request-size limit must be positive")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Batcher{opts: opts}, nil
}

func (b *Batcher) nextBatch(target Target, events []ReadEvent) (*spb.ReportReadsRequest, []ReadEvent) {
	if len(events) == 0 {
		return nil, nil
	}
	report := &spb.ReportReadsRequest{
		SourceRegion:  b.opts.Region,
		SourceGroupId: b.opts.GroupID,
		SourceNodeId:  b.opts.NodeID,
		TargetRegion:  target.Region,
		TargetGroupId: target.GroupID,
		ShardId:       b.opts.ShardID,
		BatchId:       rand.Text(),
	}
	reportBytes := proto.Size(report)
	touchBytes := proto.Size(&spb.TouchBatchRequest{ExpiresAtUnixMs: math.MaxInt64})
	requestLimit := b.opts.Raft.MaxRequestBytes()
	for i, event := range events {
		touch := &spb.KeyTouch{Key: event.Key, ObservedRev: event.ObservedRev}
		reportDelta := proto.Size(&spb.ReportReadsRequest{Touches: []*spb.KeyTouch{touch}})
		touchDelta := proto.Size(&spb.TouchBatchRequest{Touches: []*spb.KeyTouch{touch}})
		if reportBytes+reportDelta > MaxReadReportBytes || touchBytes+touchDelta > requestLimit {
			if len(report.Touches) > 0 {
				return report, events[i:]
			}
			b.opts.Logger.Warn("dropping read observation exceeding batch-size limits", "key_bytes", len(event.Key))
			continue
		}
		report.Touches = append(report.Touches, touch)
		reportBytes += reportDelta
		touchBytes += touchDelta
		if len(report.Touches) == MaxBatchSize {
			return report, events[i+1:]
		}
	}
	if len(report.Touches) == 0 {
		return nil, nil
	}
	return report, nil
}

type delivery struct {
	report   *spb.ReportReadsRequest
	deadline int64
	done     chan error
}

// Even if the old group has no leader, some keys may already have moved
// to a reachable group. Only retry an unchanged report with the same ID.
func (b *Batcher) canRetry(report *spb.ReportReadsRequest, shard uint32, target Target, resolved bool) bool {
	if resolved && (report.TargetRegion != target.Region || report.TargetGroupId != target.GroupID) {
		return false
	}
	if b.opts.Owner != nil {
		for _, t := range report.Touches {
			if b.opts.Owner(t.Key) != shard {
				return false
			}
		}
	}
	return true
}

// Regroup unsent observations, including the tail of a report split by wire
// size. Keep new reads for busy owners in the buffer until their turn.
func (b *Batcher) collect(waiting []ReadEvent, pending map[uint32]*delivery) map[uint32][]ReadEvent {
	if b.opts.Owner == nil {
		if len(waiting) == 0 {
			waiting = b.opts.Buffer.Drain(MaxBatchSize)
		}
		if len(waiting) == 0 {
			return nil
		}
		return map[uint32][]ReadEvent{b.opts.ShardID: waiting}
	}

	groups := make(map[uint32][]ReadEvent)
	group := func(events []ReadEvent) {
		for _, e := range events {
			id := b.opts.Owner(e.Key)
			groups[id] = append(groups[id], e)
		}
	}
	group(waiting)
	var eligible func(string) bool
	if len(pending) != 0 || len(groups) != 0 {
		// Record also uses this predicate between ticks. Only share a
		// snapshot of busy IDs, never the ticker's mutable queues.
		busy := make(map[uint32]bool, len(pending)+len(groups))
		for id := range pending {
			busy[id] = true
		}
		for id := range groups {
			busy[id] = true
		}
		owner := b.opts.Owner
		eligible = func(key string) bool { return !busy[owner(key)] }
	}
	group(b.opts.Buffer.drain(MaxBatchSize, eligible))
	return groups
}

// Only the ticker owns the queues. At most one RPC per shard runs at a time.
func (b *Batcher) dispatch(ctx context.Context, workers *sync.WaitGroup, sender *Sender, target Target, d *delivery) {
	d.done = make(chan error, 1)
	workers.Go(func() {
		if b.opts.TTL > 0 && b.opts.CanApplyLocally() {
			if d.deadline == 0 {
				d.deadline = time.Now().Add(b.opts.TTL).UnixMilli()
			}
			attempt, cancel := context.WithTimeout(ctx, DefaultBatchTimeout)
			defer cancel()
			_, err := b.opts.Raft.TouchBatch(attempt, &spb.TouchBatchRequest{
				Touches:         d.report.Touches,
				ExpiresAtUnixMs: d.deadline,
			})
			d.done <- err
			return
		}
		_, err := sender.Send(ctx, target, d.report)
		d.done <- err
	})
}

func (b *Batcher) Run(ctx context.Context) {
	ticker := time.NewTicker(DefaultBatchInterval)
	defer ticker.Stop()

	sender := NewSender()
	defer sender.Close()
	var workers sync.WaitGroup
	defer workers.Wait()

	pending := make(map[uint32]*delivery)
	var waiting []ReadEvent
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

		var regroup []ReadEvent
		for shard, d := range pending {
			if d.done != nil {
				select {
				case err := <-d.done:
					if err == nil {
						delete(pending, shard)
						continue
					}
					b.opts.Logger.Debug("read batch delivery failed", "batch_id", d.report.BatchId, "error", err)
					d.done = nil
				default:
					continue
				}
			}
			target, ok := b.opts.ResolveTarget(shard)
			if !b.canRetry(d.report, shard, target, ok) {
				for _, t := range d.report.Touches {
					regroup = append(regroup, ReadEvent{Key: t.Key, ObservedRev: t.ObservedRev})
				}
				delete(pending, shard)
			} else if ok {
				b.dispatch(ctx, &workers, sender, target, d)
			}
		}

		if b.opts.Owner == nil && len(pending) != 0 {
			continue
		}
		// A failed prefix precedes the tail left by nextBatch, including
		// when only part of the prefix has moved to another owner.
		if len(regroup) != 0 {
			waiting = append(regroup, waiting...)
		}
		groups := b.collect(waiting, pending)
		waiting = nil
		for shard, events := range groups {
			target, ok := b.opts.ResolveTarget(shard)
			if !ok || pending[shard] != nil {
				waiting = append(waiting, events...)
				continue
			}
			report, rest := b.nextBatch(target, events)
			waiting = append(waiting, rest...)
			if report != nil {
				d := &delivery{report: report}
				pending[shard] = d
				b.dispatch(ctx, &workers, sender, target, d)
			}
		}
	}
}
