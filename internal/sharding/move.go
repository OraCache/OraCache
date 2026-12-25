package sharding

import (
	"context"
	"errors"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type attempt struct {
	region   string
	transfer *spb.Transfer
}

var peerBlocked = status.Error(codes.FailedPrecondition, "another region is blocked")

func (c *Cluster) begin(region string, id uint32) (*attempt, error) {
	if err := c.lockChange(c.ctx); err != nil {
		return nil, err
	}
	defer c.unlockChange()
	// A blocked peer may be the only region that can drain our outbox.
	// Park between attempts, after RESUME/DISCARD or ACTIVATE/CLEANUP.
	// Recovery of a pending transfer always runs before this check.
	if c.active.Status == "BLOCKED" {
		return nil, peerBlocked
	}
	top := c.topology.Load()
	src := top.Current[region].Buckets[id]
	shard := top.Target[id]
	c.nextID++
	a := &attempt{region: region, transfer: &spb.Transfer{
		Id: c.nextID, Bucket: id, From: src,
		To: &spb.Route{ShardId: shard, GroupId: c.cfg.Groups[shard][region], Epoch: src.Epoch + 1},
	}}
	p := c.active.Regions[region]
	p.Bucket, p.Phase, p.Reason = id, "COPYING", ""
	// Reserve the ID before any Raft group can observe it.
	c.transfers[region] = a.transfer
	if err := c.save(c.ctx, top); err != nil {
		delete(c.transfers, region)
		return nil, err
	}
	return a, nil
}

func (c *Cluster) phase(a *attempt, phase string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.active.Regions[a.region]
	previous := p.Phase
	p.Phase, p.Reason = phase, ""
	return previous
}

// Regions follow the same ordered list. A secondary can copy concurrently
// but must keep serving the old route until the master can publish evictions.
// Otherwise the secondary may fill the space required to ACK a pending Put
// while the master's full outbox prevents it from evicting that very key.
func (c *Cluster) waitForMaster(a *attempt) error {
	if a.region == c.cfg.Master {
		return nil
	}
	for {
		c.mu.Lock()
		p := c.active.Regions[a.region]
		if c.active.Regions[c.cfg.Master].Completed > p.Completed {
			c.mu.Unlock()
			return nil
		}
		progress := c.masterProgress
		if progress == nil {
			c.mu.Unlock()
			return status.Error(codes.FailedPrecondition, "master transfer blocked")
		}
		p.Phase = "WAITING_MASTER"
		c.mu.Unlock()
		select {
		case <-progress:
		case <-c.ctx.Done():
			return c.ctx.Err()
		}
	}
}

// Called under mu both for a new plan and after claiming a saved one.
func (c *Cluster) startRegions() {
	op := c.active
	if op.Regions[c.cfg.Master].Phase != "BLOCKED" {
		c.masterProgress = make(chan struct{})
	}
	for _, region := range c.regions {
		p := op.Regions[region]
		if p.Phase == "DONE" || p.Phase == "BLOCKED" {
			continue
		}
		moves, pending := c.moves[p.Completed:], c.transfers[region]
		c.wg.Go(func() { c.runRegion(op, region, moves, pending) })
	}
}

func (c *Cluster) runRegion(op *spb.Operation, region string, moves []uint32, pending *spb.Transfer) {
	p := op.Regions[region]
	// A partial resume may have a preflight failure in every region. Keep
	// that reason when the pending transfer finishes and BEGIN is denied.
	var blockedReason string
	if p.Phase == "PLANNED" && pending != nil {
		blockedReason = p.Reason
	}
	for _, id := range moves {
		err := c.move(region, id, pending)
		pending = nil
		if c.lockChange(c.ctx) != nil {
			return
		}
		if region == c.cfg.Master {
			close(c.masterProgress)
			c.masterProgress = nil
			if err == nil {
				c.masterProgress = make(chan struct{})
			}
		}
		if err != nil {
			p.Reason = status.Convert(err).Message()
			if err == peerBlocked && blockedReason != "" {
				p.Reason = blockedReason
			} else if err != peerBlocked {
				p.Reason = p.Phase + ": " + p.Reason
			}
			p.Phase, op.Status = "BLOCKED", "BLOCKED"
			c.saveProgress(op, p)
			c.unlockChange()
			return
		}
		delete(c.transfers, region)
		p.Reason = ""
		p.Completed++
		if p.Completed == p.Total {
			p.Phase = "DONE"
			c.finishRegion(op)
			c.saveProgress(op, p)
		}
		// Otherwise the next BEGIN records progress. A restart in between
		// can safely repeat the previous ACTIVATE and CLEANUP.
		c.unlockChange()
	}
}

func (c *Cluster) finishRegion(op *spb.Operation) {
	for _, progress := range op.Regions {
		if progress.Phase != "DONE" {
			return
		}
	}
	op.Status, c.active, c.moves = "DONE", nil, nil
}

func wait(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func controlCommand(t *spb.Transfer, step spb.Control_Step, j *spb.Journal, pos uint64) *spb.Command {
	control := &spb.Control{Step: step, Transfer: t, Journal: j, Position: pos}
	return &spb.Command{Request: &spb.Command_Control{Control: control}}
}

// Use the same sealed IMPORT on both sides of the precheck. The immutable
// snapshot is already on the destination and is never part of this proposal.
func fitsFinalImport(t *spb.Transfer, j *spb.Journal) bool {
	final := &spb.Journal{Position: j.Position, Changes: j.Changes, Sealed: true}
	return shardraft.BucketCommandSize(controlCommand(t, spb.Control_IMPORT, final, 0)) <= finalBytes
}

func (c *Cluster) command(ctx context.Context, a *attempt, step spb.Control_Step, j *spb.Journal, pos uint64) (*spb.Result, error) {
	t := a.transfer
	group := t.From.GroupId
	switch step {
	case spb.Control_IMPORT, spb.Control_ACTIVATE, spb.Control_DISCARD:
		group = t.To.GroupId
	}
	out, err := c.groups[group].ApplyBucket(ctx, controlCommand(t, step, j, pos))
	if err != nil {
		c.phase(a, step.String())
	}
	return out, err
}

func (c *Cluster) copy(a *attempt) error {
	snapshot, err := c.command(c.ctx, a, spb.Control_BEGIN, nil, 0)
	if err != nil {
		return err
	}
	src := c.groups[a.transfer.From.GroupId]
	pages, position := snapshot.GetJournal().GetPages(), snapshot.GetJournal().GetPosition()
	for num := uint32(1); ; num++ {
		j := snapshot.GetJournal()
		if j.GetSnapshot() == nil || j.Page != num || j.Pages != pages || num > pages || j.Position != position {
			return status.Error(codes.Aborted, "inconsistent export page")
		}
		if _, err = c.command(c.ctx, a, spb.Control_IMPORT, j, 0); err != nil {
			return err
		}
		if num == pages {
			break
		}
		req := proto.Clone(a.transfer).(*spb.Transfer)
		req.Page = num + 1
		snapshot, err = src.ReadBucket(c.ctx, &spb.Query{Request: &spb.Query_Export{Export: req}})
		if err != nil {
			return err
		}
	}
	// Wait outside the cutover deadline and re-read the tail afterwards.
	// The source still accepts writes and replication during this wait.
	if err := c.waitForMaster(a); err != nil {
		return err
	}
	c.phase(a, "CATCHING_UP")
	for {
		out, err := src.ReadBucket(c.ctx, &spb.Query{Request: &spb.Query_Export{Export: a.transfer}})
		if err != nil {
			return err
		}
		// Once the whole outstanding tail fits, copy the last changes under
		// the seal. The source checks the actual bytes again at apply time.
		if out.Position == out.Journal.Position+uint64(len(out.Journal.Changes)) && fitsFinalImport(a.transfer, out.Journal) {
			return nil
		}
		if len(out.Journal.Changes) == 0 {
			return status.Error(codes.ResourceExhausted, "final import metadata exceeds cutover limit")
		}
		ack, err := c.command(c.ctx, a, spb.Control_IMPORT, out.Journal, 0)
		if err != nil {
			return err
		}
		if _, err = c.command(c.ctx, a, spb.Control_TRIM, nil, ack.Position); err != nil {
			return err
		}
	}
}

func (c *Cluster) cutover(a *attempt) error {
	c.phase(a, "SWITCHING")
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.CutoverTimeout)
	defer cancel()
	final, err := c.command(ctx, a, spb.Control_SEAL, nil, 0)
	if err != nil {
		return err
	}
	c.phase(a, "SEALED")
	ack, err := c.command(ctx, a, spb.Control_IMPORT, final.Journal, 0)
	if err != nil {
		return err
	}
	if !final.Journal.Sealed || ack.Position != final.Journal.Position+uint64(len(final.Journal.Changes)) {
		return fenced
	}
	return c.commit(ctx, a)
}

// Only the worker for this region can publish the move. Clone the latest
// map under the lock to keep concurrent commits in the other region.
func (c *Cluster) commit(ctx context.Context, a *attempt) error {
	if err := c.lockChange(ctx); err != nil {
		return err
	}
	defer c.unlockChange()
	top, t := c.topology.Load(), a.transfer
	if top.Target[t.Bucket] != t.To.ShardId || !proto.Equal(top.Current[a.region].Buckets[t.Bucket], t.From) {
		return fenced
	}
	next := proto.Clone(top).(*spb.Topology)
	next.Current[a.region].Buckets[t.Bucket] = t.To
	next.Revision++
	if deadline, _ := ctx.Deadline(); ctx.Err() != nil || !time.Now().Before(deadline) {
		return status.Error(codes.DeadlineExceeded, "cutover deadline exceeded")
	}
	if err := c.save(ctx, next); err != nil {
		return err
	}
	c.topology.Store(next)
	return nil
}

func transient(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	code := status.Code(err)
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Aborted:
		return true
	case codes.FailedPrecondition, codes.ResourceExhausted:
		for _, d := range status.Convert(err).Details() {
			info, ok := d.(*errdetails.ErrorInfo)
			if !ok || info.Domain != "oracache.shardraft" {
				continue
			}
			if code == codes.FailedPrecondition && info.Reason == "NOT_LEADER" ||
				code == codes.ResourceExhausted && info.Reason == "RAFT_BUSY" {
				return true
			}
		}
	}
	return false
}

// Keep the decision and transfer ID across retries. The remote Group resolves
// the leader on every call. All four final commands are idempotent and need no
// additional Store space, so Raft admission pressure is also retryable here.
func (c *Cluster) finalize(a *attempt, step spb.Control_Step) error {
	delay := 25 * time.Millisecond
	for c.ctx.Err() == nil {
		_, err := c.command(c.ctx, a, step, nil, 0)
		if !transient(err) && status.Code(err) != codes.ResourceExhausted {
			return err
		}
		c.retry(a, "", err)
		if !wait(c.ctx, delay) {
			break
		}
		delay = min(2*delay, time.Second)
	}
	return c.ctx.Err()
}

func (c *Cluster) retry(a *attempt, phase string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.active.Regions[a.region]
	if phase != "" {
		p.Phase = phase
	}
	p.Reason = status.Convert(err).Message()
	p.Retries++
}

// cutover publishes the route exactly once. After success, only retry
// ACTIVATE and CLEANUP with the same transfer ID. Before publication,
// always reopen the source, even on a permanent refusal.
func (c *Cluster) move(region string, id uint32, pending *spb.Transfer) error {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, time.Second) {
		var a *attempt
		var err error
		if pending != nil {
			// The durable owner is the decision, even if the last RPC
			// completed and only its reply was lost.
			a = &attempt{region: region, transfer: pending}
			pending = nil
			if proto.Equal(c.topology.Load().Current[region].Buckets[id], a.transfer.From) {
				err = status.Error(codes.Aborted, "interrupted before cutover")
			}
		} else {
			a, err = c.begin(region, id)
			if err != nil {
				return err
			}
			if err = c.copy(a); err == nil {
				err = c.cutover(a)
			}
		}
		if c.ctx.Err() != nil {
			return c.ctx.Err()
		}
		if err == nil {
			c.phase(a, "ACTIVATING")
			if err := c.finalize(a, spb.Control_ACTIVATE); err != nil {
				return err
			}
			c.phase(a, "CLEANUP")
			return c.finalize(a, spb.Control_CLEANUP)
		}

		failedAt := c.phase(a, "RESUMING")
		if err := c.finalize(a, spb.Control_RESUME); err != nil {
			return err
		}
		c.phase(a, "DISCARDING")
		if err := c.finalize(a, spb.Control_DISCARD); err != nil {
			return err
		}
		// Both sides have acknowledged the abort. No recovery work remains
		// for this transfer, even if the next BEGIN is blocked.
		c.mu.Lock()
		delete(c.transfers, region)
		c.mu.Unlock()
		if !transient(err) && !errors.Is(err, expired) && !errors.Is(err, behind) &&
			!errors.Is(err, waitForReceipts) && !errors.Is(err, waitForEvictions) && !errors.Is(err, waitForOutbox) {
			// Successful cleanup must not hide the step that actually failed.
			c.phase(a, failedAt)
			return err
		}
		c.retry(a, "ABORTED", err)
		if !wait(c.ctx, delay) {
			return c.ctx.Err()
		}
	}
}
