package shardraft

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	bpb "github.com/OraCache/oracache/gen/sharding/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/partition"
	"go.etcd.io/raft/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// MaxClockSkew bounds wall-clock disagreement between members and wall-clock
// drift from each process's initial monotonic anchor during GC verification.
const MaxClockSkew = 2 * time.Second

const idempotencyTick = time.Second

type idempotencyStateMachine interface {
	ApplyIdempotent(proto.Message, uint64, int64) (proto.Message, error)
	ExpireIdempotencyRecords(uint64)
	HasIdempotencyRecords() bool
}

type idempotencyProof struct {
	term, config uint64
}

type idempotencyProber interface {
	probeIdempotency(context.Context, string, Peer) (capabilitySample, error)
}

type capabilitySample struct {
	Policy string
	PeerID uint64
	Wall   time.Time
	Stable bool
}

// HasIdempotencyKey reports whether the request contains a nonempty mutation ID.
func HasIdempotencyKey(req any) bool {
	write, ok := idempotencyRequest(req).(interface{ GetIdempotencyKey() string })
	return ok && write.GetIdempotencyKey() != ""
}

func idempotencyRequest(req any) any {
	switch r := req.(type) {
	case *bpb.Command:
		if r.GetPut() != nil {
			return r.GetPut()
		}
		return r.GetDelete()
	case *spb.PutWithExpirationRequest:
		return r.GetRequest()
	case *spb.BatchPutWithExpirationRequest:
		return r.GetRequest()
	default:
		return req
	}
}

func (op operation) maintenance() bool { return op == opEnableIdempotency || op == opExpireIdempotency }

func (n *Instance) validatePartition(req proto.Message) error {
	count := n.cfg.PartitionCount
	if count == 0 {
		return nil // the caller validates partition routing
	}
	check := func(key string) error {
		if partition.Of(key, count) != n.cfg.ShardID {
			return status.Error(codes.InvalidArgument, "all items must belong to this Partition")
		}
		return nil
	}
	switch r := idempotencyRequest(req).(type) {
	case *pb.PutRequest:
		return check(r.Key)
	case *pb.DeleteRequest:
		return check(r.Key)
	case *pb.BatchPutRequest:
		for _, item := range r.Items {
			if err := check(item.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (n *Instance) applyCommand(op operation, payload []byte) (proto.Message, error) {
	if op == opEnableIdempotency {
		if n.cfg.IdempotencyPolicy == "" || string(payload) != n.cfg.IdempotencyPolicy {
			return nil, errors.New("Raft entry requires matching idempotency_v1 settings")
		}
		n.idempotencyEnabled = true
		n.enableIndex = 0
		return nil, nil
	}
	var req proto.Message
	if op != opExpireIdempotency {
		var err error
		req, err = decodeRequest(op, payload)
		if err != nil {
			return nil, errors.New("invalid committed request")
		}
		if !HasIdempotencyKey(req) {
			return n.execute(req, false)
		}
	}
	sm, ok := n.cache.(idempotencyStateMachine)
	if !ok || !n.idempotencyEnabled {
		return nil, errors.New("idempotency command requires enabled Raft Group")
	}
	if op == opExpireIdempotency {
		if len(payload) != 8 {
			return nil, errors.New("invalid idempotency cutoff")
		}
		cutoff := binary.BigEndian.Uint64(payload)
		if cutoff > n.idempotencyClock {
			if cutoff != n.idempotencyClock+1 {
				return nil, errors.New("invalid logical clock advance")
			}
			n.idempotencyClock = cutoff
			sm.ExpireIdempotencyRecords(cutoff)
		}
		return nil, nil
	}
	return sm.ApplyIdempotent(req, n.idempotencyClock, n.cfg.IdempotencyBytes)
}

func (n *Instance) proposeIdempotency(id requestID, p *pendingRequest) {
	p.readReady = false
	fail := func(err error) {
		delete(n.pending, id)
		p.reply <- result{err: err}
	}
	if err := p.ctx.Err(); err != nil {
		fail(status.FromContextError(err).Err())
		return
	}
	s := n.raw.BasicStatus()
	if p.proof == nil || s.RaftState != raft.StateLeader || s.Term != p.proof.term ||
		n.configIndex != p.proof.config || len(n.conf.VotersOutgoing) != 0 ||
		(n.proposing != nil && n.proposalTerm == s.Term) {
		fail(unavailable("idempotency maintenance needs a verified stable configuration"))
		return
	}
	if p.op == opEnableIdempotency && n.idempotencyEnabled {
		fail(nil)
		return
	}
	var payload []byte
	if p.op == opEnableIdempotency {
		// ReadIndex fences older leaders. Block subsequent membership proposals
		// until this entry has applied or leadership has changed.
		if n.enableIndex > n.applied && n.proposalTerm == s.Term {
			fail(unavailable("idempotency enablement is pending"))
			return
		}
		payload = []byte(n.cfg.IdempotencyPolicy)
	} else {
		if !n.idempotencyEnabled || n.idempotencyClock >= math.MaxUint64-301 || !clockStable(n.clockAnchor, time.Now()) {
			fail(unavailable("idempotency logical clock cannot advance"))
			return
		}
		payload = binary.BigEndian.AppendUint64(nil, n.idempotencyClock+1)
	}
	if err := n.raw.Propose(encodeCommand(p.op, id, payload)); err != nil {
		fail(unavailable("Raft rejected idempotency maintenance"))
		return
	}
	if p.op == opEnableIdempotency {
		n.enableIndex, n.proposalTerm = n.lastIndex+1, s.Term
	}
}

func (n *Instance) maintainIdempotency(ctx context.Context, prober idempotencyProber) {
	ticker := time.NewTicker(idempotencyTick)
	defer ticker.Stop()
	var previousTerm, previousConfig uint64
	var verifiedTime bool
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		view := n.heartbeat.Load()
		s, membership := view.status, view.membership
		if s.Role != "StateLeader" || !s.Ready || membership.Joint || (s.IdempotencyEnabled && !view.hasIdempotencyRecords) {
			previousTerm, previousConfig, verifiedTime = 0, 0, false
			continue
		}
		sameConfiguration := previousTerm == s.Term && previousConfig == membership.Index
		previousTerm, previousConfig = s.Term, membership.Index
		op := opEnableIdempotency
		if s.IdempotencyEnabled {
			op = opExpireIdempotency
		}
		sampledAt := time.Now()
		probeCtx, cancel := context.WithTimeout(ctx, idempotencyTick)
		healthy := n.verifyIdempotency(probeCtx, prober, membership, op == opExpireIdempotency)
		cancel()
		verified := healthy && sameConfiguration && (op == opEnableIdempotency || verifiedTime)
		verifiedTime = healthy && op == opExpireIdempotency
		if verified {
			callCtx, cancel := context.WithDeadline(ctx, sampledAt.Add(2*idempotencyTick))
			n.submitIdempotency(callCtx, op, idempotencyProof{term: s.Term, config: membership.Index})
			cancel()
		}
		// Reset after the proposal/response. Ticker catch-up cannot credit an
		// interval that elapsed before the preceding maintenance command.
		ticker.Reset(idempotencyTick)
	}
}

func (n *Instance) verifyIdempotency(ctx context.Context, prober idempotencyProber, membership Membership, verifyTime bool) bool {
	before := time.Now()
	if verifyTime && !clockStable(n.clockAnchor, before) {
		return false
	}
	for _, member := range membership.Members {
		if member.ID == n.cfg.PeerID {
			continue
		}
		start := time.Now()
		sample, err := prober.probeIdempotency(ctx, n.cfg.GroupID, member.Peer)
		end := time.Now()
		if err != nil || sample.Policy != n.cfg.IdempotencyPolicy || sample.PeerID != member.ID ||
			(verifyTime && (!sample.Stable || !clockStable(n.clockAnchor, end) || !clocksAgree(start, end, sample.Wall))) {
			return false
		}
	}
	return len(membership.Members) > 0
}

func clockStable(anchor, now time.Time) bool {
	return clockOffsetWithinSkew(now.Round(0).Sub(anchor.Round(0)), now.Sub(anchor))
}

func clockOffsetWithinSkew(wall, elapsed time.Duration) bool {
	delta := wall - elapsed
	return delta >= -MaxClockSkew && delta <= MaxClockSkew
}

func clocksAgree(start, end, remote time.Time) bool {
	return !remote.Before(end.Round(0).Add(-MaxClockSkew)) && !remote.After(start.Round(0).Add(MaxClockSkew))
}

func (n *Instance) submitIdempotency(ctx context.Context, op operation, proof idempotencyProof) {
	r := request{ctx: ctx, op: op, proof: &proof, reply: make(chan result, 1)}
	select {
	case n.requests <- r:
	case <-ctx.Done():
		return
	}
	select {
	case <-r.reply:
	case <-ctx.Done():
	}
}
