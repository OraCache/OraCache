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
)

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
	switch step {
	case spb.Control_RESUME, spb.Control_DISCARD:
		if a.decision != "ABORT" {
			return nil, fenced
		}
	case spb.Control_ACTIVATE, spb.Control_CLEANUP:
		if a.decision != "COMMIT" {
			return nil, fenced
		}
	}
	t := a.transfer
	group := t.From.GroupId
	switch step {
	case spb.Control_IMPORT, spb.Control_ACTIVATE, spb.Control_DISCARD:
		group = t.To.GroupId
	}
	return c.groups[group].ApplyBucket(ctx, controlCommand(t, step, j, pos))
}

func (c *Cluster) copy(a *attempt) error {
	snapshot, err := c.command(c.ctx, a, spb.Control_BEGIN, nil, 0)
	if err != nil {
		return err
	}
	if _, err := c.command(c.ctx, a, spb.Control_IMPORT, snapshot.Journal, 0); err != nil {
		return err
	}
	// Wait outside the cutover deadline and re-read the tail afterwards.
	// The source still accepts writes and replication during this wait.
	if err := c.waitForMaster(a); err != nil {
		return err
	}
	c.phase(a, "CATCHING_UP")
	src := c.groups[a.transfer.From.GroupId]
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
	ctx, cancel := context.WithDeadline(c.ctx, a.deadline)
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
	return nil
}

// gRPC preserves status codes and messages, not Go error identity.
func sameStatus(err, want error) bool {
	return errors.Is(err, want) || status.Code(err) == status.Code(want) && status.Convert(err).Message() == status.Convert(want).Message()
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
		c.mu.Lock()
		p := c.active.Regions[a.region]
		p.Reason = err.Error()
		p.Retries++
		c.mu.Unlock()
		if !wait(c.ctx, delay) {
			break
		}
		delay = min(2*delay, time.Second)
	}
	return c.ctx.Err()
}

func (c *Cluster) move(a *attempt) error {
	err := c.copy(a)
	if err == nil {
		err = c.cutover(a)
	}
	if c.ctx.Err() != nil {
		return c.ctx.Err()
	}
	retry := err == nil || sameStatus(err, expired) || sameStatus(err, behind) ||
		sameStatus(err, waitForEvictions) || sameStatus(err, waitForOutbox) || transient(err)
	if !c.decide(a, err == nil) {
		// Only the CP can issue these commands. Their transfer fences also
		// reject late SEAL/IMPORT proposals after a client-side timeout.
		c.phase(a, "RESUMING")
		if err := c.finalize(a, spb.Control_RESUME); err != nil {
			return err
		}
		c.phase(a, "DISCARDING")
		if discardErr := c.finalize(a, spb.Control_DISCARD); discardErr != nil {
			return discardErr
		}
		// Even a permanent refusal (e.g. no room on the destination) must
		// release a sealed source before the operation becomes BLOCKED.
		if !retry {
			return err
		}
		if err != nil {
			a.retryReason = status.Convert(err).Message()
		}
		return nil
	}
	c.phase(a, "ACTIVATING")
	if err := c.finalize(a, spb.Control_ACTIVATE); err != nil {
		return err
	}
	c.phase(a, "CLEANUP")
	return c.finalize(a, spb.Control_CLEANUP)
}
