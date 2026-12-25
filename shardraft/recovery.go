package shardraft

import (
	"context"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

type recoveryMachine interface {
	imageStateMachine
	ReleaseForRestore()
}

type streamOffer struct {
	message raftpb.Message
	result  chan error
}

// The owner, not the HTTP handler, decides whether the old state can be
// discarded. A cancelled request after that decision must still retry.
func (n *Instance) offerStream(ctx context.Context, m raftpb.Message) error {
	offer := streamOffer{m, make(chan error, 1)}
	select {
	case n.offers <- offer:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return unavailable("instance stopped")
	}
	select {
	case err := <-offer.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return unavailable("instance stopped")
	}
}

// Check the routing records before the irreversible release, not after restore.
func (n *Instance) validateStreamRegistry(meta snapshotMetadata, md raftpb.SnapshotMetadata) error {
	if meta.Index > md.Index || len(meta.Peers) > maxKnownPeers || len(md.ConfState.Voters) == 0 {
		return fmt.Errorf("invalid snapshot registry")
	}
	for id, p := range meta.Peers {
		if id == 0 || p.ID != id || raft.IsLocalMsgTarget(id) {
			return fmt.Errorf("invalid snapshot peer %d", id)
		}
		if t, ok := n.transport.(MembershipTransport); ok {
			if err := t.ValidatePeer(p); err != nil {
				return err
			}
		}
	}
	cs := md.ConfState
	for _, set := range [][]uint64{cs.Voters, cs.VotersOutgoing, cs.Learners, cs.LearnersNext} {
		if len(set) > maxKnownPeers {
			return fmt.Errorf("oversized snapshot configuration")
		}
		for _, id := range set {
			if _, ok := meta.Peers[id]; !ok {
				return fmt.Errorf("missing snapshot peer %d", id)
			}
		}
	}
	// RawNode treats an unrestorable configuration as a fatal invariant violation.
	tr := tracker.MakeProgressTracker(1, 0)
	var err error
	tr.Config, tr.Progress, err = confchange.Restore(confchange.Changer{Tracker: tr, LastIndex: md.Index}, cs)
	if err != nil {
		return err
	}
	return cs.Equivalent(tr.ConfState())
}

// Require a gap beyond the entire local log, not just applied. Otherwise
// etcd/raft may fast-forward Commit without producing a Ready.Snapshot.
func (n *Instance) validStream(m raftpb.Message) bool {
	s := n.raw.BasicStatus()
	md := m.Snapshot.Metadata
	cs := md.ConfState
	return s.RaftState == raft.StateFollower && m.Term == s.Term && m.From == s.Lead &&
		n.known.Load().(map[uint64]bool)[m.From] && md.Term <= m.Term && md.Index > n.lastIndex &&
		(slices.Contains(cs.Voters, m.To) || slices.Contains(cs.VotersOutgoing, m.To) || slices.Contains(cs.Learners, m.To))
}

func (n *Instance) beginStream(m raftpb.Message) error {
	if !n.validStream(m) || n.checkpointDone != nil {
		return unavailable("snapshot is not a newer image from the current leader")
	}
	if n.recovering {
		return nil
	}
	if len(n.sendingImage) != 0 {
		return unavailable("outgoing snapshot still pins the arena")
	}
	// In RF3 the other voter must already be able to supply a replacement.
	// A replicated but unapplied log is not enough: after election its no-op
	// would need our append ACK, which is fenced until the snapshot arrives.
	cs := m.Snapshot.Metadata.ConfState
	if slices.Contains(cs.Voters, m.To) && len(cs.Voters) == 3 && m.Commit <= n.lastIndex {
		return unavailable("waiting for another voter to apply past the local log")
	}
	n.recovering = true
	n.publish(true, "")
	for id, p := range n.pending {
		p.reply <- result{err: unavailable("restoring snapshot; proposed writes may have committed")}
		delete(n.pending, id)
	}
	// The local checkpoint also pins the old arena. Never campaign or export
	// this placeholder again until replaced by an accepted complete image.
	n.image = nil
	n.cache.(recoveryMachine).ReleaseForRestore()
	return nil
}

// RequestSnapshot rides on the otherwise unused Index of MsgHeartbeatResp.
// This also retries in an idle shard without appends. Do not overload Context:
// it carries ReadIndex. Neither Match nor the follower's log is reset.
func (n *Instance) requestSnapshot(m *raftpb.Message) {
	if len(n.snapshotSlot) != 0 || time.Now().Before(n.retryAfter) {
		return
	}
	m.Index = n.lastIndex + 1
	n.retryAfter = time.Now().Add(n.cfg.TickInterval * time.Duration(n.cfg.ElectionTicks))
}

// Reply with an applied, committed image without compacting the leader's log
// or changing its published checkpoint. RawNode didn't schedule this send, so
// its transport completion must not drive RawNode.ReportSnapshot.
func (n *Instance) sendRequestedSnapshot(to, term, minimum uint64) {
	s := n.raw.BasicStatus()
	if s.RaftState != raft.StateLeader || s.Term != term || n.applied < minimum || n.applied > s.Commit ||
		(!n.isVoter(to) && !n.isLearner(to)) || n.sendingImage[to] {
		return
	}
	machine, ok := n.cache.(imageStateMachine)
	if _, stream := n.transport.(SnapshotTransport); !ok || !stream {
		return
	}
	if blocked, ok := n.cache.(interface{ CheckpointBlocked() bool }); ok && blocked.CheckpointBlocked() {
		return
	}
	entryTerm, err := n.storage.Term(n.applied)
	if err != nil {
		return
	}
	id, err := transferID()
	if err != nil {
		return
	}
	meta := n.registry()
	meta.Image = &imageRef{ID: id}
	data, err := frameSnapshotMeta(meta, wireOverhead)
	if err != nil {
		return
	}
	image := machine.CaptureImage()
	if n.checkSendable(data, image) != nil {
		return
	}
	msg := raftpb.Message{Type: raftpb.MsgSnap, From: n.cfg.PeerID, To: to, Term: s.Term, Snapshot: &raftpb.Snapshot{
		Metadata: raftpb.SnapshotMetadata{ConfState: n.confClone(), Index: n.applied, Term: entryTerm}, Data: data,
	}}
	wire, err := msg.Marshal()
	if err != nil {
		return
	}
	select {
	case n.outbound[to] <- outgoing{data: wire, message: msg, image: image, snapshot: true, requested: true}:
		n.sendingImage[to] = true
	default:
	}
}
