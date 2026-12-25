package shardraft

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type result struct {
	message    proto.Message
	membership *MembershipResult
	err        error
}
type request struct {
	ctx            context.Context
	op             operation
	data           []byte
	idempotent     bool
	reply          chan result
	change         *MembershipChange
	capability     bool
	proof          *idempotencyProof
	learnerChecked bool
	// borrow asks a Get to return state-machine bytes without copying. Only the
	// gRPC server adapter sets it, because it marshals the response immediately.
	borrow bool
	// framed means data is a command frame: commandHeader reserved bytes (filled
	// when the proposal ID is assigned) followed by the marshalled request.
	framed bool
}

func (r request) body() []byte {
	if r.framed {
		return r.data[commandHeader:]
	}
	return r.data
}

type pendingRequest struct {
	request
	readIndex     uint64
	readReady     bool
	readStarted   time.Time
	adminVerified bool
}
type outgoing struct {
	requested bool
	data      []byte
	snapshot  bool
	// image is set for a metadata-only MsgSnap: message is the original, data
	// its serialization.
	image   SnapshotImage
	message raftpb.Message
}
type incoming struct {
	message    raftpb.Message
	receivedAt time.Time
}
type delivery struct {
	requested bool
	to        uint64
	snapshot  bool
	err       error
}

type heartbeatSnapshot struct {
	status                Status
	membership            Membership
	hasIdempotencyRecords bool
}

// Instance owns one peer and one cache. All Raft and cache calls are serialized
// by Run. An Instance is single-use: restarting without term/vote is unsafe.
type Instance struct {
	cfg              Config
	wireGroup        string
	cache            StateMachine
	transport        Transport
	raw              *raft.RawNode
	storage          *raft.MemoryStorage
	peers            map[uint64]Peer
	requests         chan request
	incoming         chan incoming
	offers           chan streamOffer
	snapshots        chan stagedSnapshot // detached images from ReceiveSnapshot
	snapshotSlot     chan struct{}       // one incoming transfer at a time
	deliveries       chan delivery
	outbound         map[uint64]chan outgoing
	stop             chan struct{}
	done             chan struct{}
	mu               sync.Mutex
	lifecycle        int // 0 constructed, 1 running, 2 stopped
	stopOnce         sync.Once
	observed         atomic.Pointer[Status]
	heartbeat        atomic.Pointer[heartbeatSnapshot]
	membershipEvents chan struct{}
	known            atomic.Value // immutable map used by concurrent Step calls
	// Fields below belong exclusively to Run.
	recovering         bool
	retryAfter         time.Time
	sendingImage       map[uint64]bool
	peerApplied        map[uint64]uint64
	pending            map[requestID]*pendingRequest
	sequence           uint64
	applied            uint64
	snapshotIndex      uint64
	lastCheckpoint     CheckpointStats
	checkpointDone     <-chan checkpointResult
	lastIndex          uint64
	conf               raftpb.ConfState
	configIndex        uint64
	removed            map[uint64]bool
	operations         map[string]membershipRecord
	proposing          *MembershipChange
	proposalTerm       uint64
	leaderTerm         uint64
	leaderID           uint64
	leaderCommit       uint64
	leaderUntil        time.Time
	idempotencyEnabled bool
	idempotencyClock   uint64
	enableIndex        uint64
	clockAnchor        time.Time
	workerCtx          context.Context
	workers            sync.WaitGroup
	deferredFor        uint64
	image              *publishedImage // source of the snapshot held in storage
	staged             *stagedSnapshot // image of the message being stepped
}

// NewInstance bootstraps a group, or prepares an empty joining member.
// Every initial peer must receive the same group identity and peer list.
// The cache must be empty unless SnapshotOnBootstrap is set for a fresh seed.
// No goroutines or network listeners are started here.
func NewInstance(cfg Config, cache StateMachine, transport Transport) (*Instance, error) {
	cfg, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	if cfg.IdempotencyPolicy != "" {
		if _, ok := cache.(idempotencyStateMachine); !ok {
			return nil, fmt.Errorf("idempotency_v1 requires a compatible state machine")
		}
		if _, ok := transport.(idempotencyProber); !ok {
			return nil, fmt.Errorf("idempotency_v1 requires capability probes")
		}
	}
	if cache == nil || transport == nil {
		return nil, fmt.Errorf("cache and transport are required")
	}

	if cfg.StreamRecovery {
		_, image := cache.(recoveryMachine)
		_, stream := transport.(SnapshotTransport)
		if !image || !stream {
			return nil, fmt.Errorf("stream recovery requires a releasable image machine and streaming transport")
		}
	}
	if cfg.TTL > 0 {
		if _, ok := cache.(TTLStateMachine); !ok {
			return nil, fmt.Errorf("TTL requires a TTLStateMachine")
		}
	}

	if sm, ok := cache.(interface{ ValidateCheckpointBudget(int64) error }); ok {
		if err := sm.ValidateCheckpointBudget(cfg.MaxWireBytes - wireOverhead - membershipReserve); err != nil {
			return nil, fmt.Errorf("MaxWireBytes=%d too small: %w", cfg.MaxWireBytes, err)
		}
	}
	storage := raft.NewMemoryStorage()
	rc := &raft.Config{
		ID: cfg.PeerID, Storage: storage,
		ElectionTick: cfg.ElectionTicks, HeartbeatTick: cfg.HeartbeatTicks,
		MaxSizePerMsg: 1 << 20, MaxCommittedSizePerReady: 16 << 20,
		MaxUncommittedEntriesSize: 64 << 20, MaxInflightMsgs: 64,
		CheckQuorum: true, PreVote: true, ReadOnlyOption: raft.ReadOnlySafe,
		DisableProposalForwarding: true, Logger: cfg.Logger,
	}
	if cfg.BoundedReplication {
		// Heartbeats and empty appends don't count against the inflight window.
		rc.MaxInflightMsgs = 4
		rc.MaxInflightBytes = 128 << 20
		rc.MaxUncommittedEntriesSize = 128 << 20
	}
	raw, err := raft.NewRawNode(rc)
	if err != nil {
		return nil, err
	}
	n := &Instance{
		cfg: cfg, wireGroup: cfg.GroupID, cache: cache, transport: transport, raw: raw, storage: storage, clockAnchor: time.Now(),
		peers: make(map[uint64]Peer), requests: make(chan request),
		incoming: make(chan incoming, 64), deliveries: make(chan delivery, 64),
		offers: make(chan streamOffer), sendingImage: make(map[uint64]bool),
		peerApplied: make(map[uint64]uint64),
		snapshots:   make(chan stagedSnapshot), snapshotSlot: make(chan struct{}, 1),
		outbound: make(map[uint64]chan outgoing), stop: make(chan struct{}), done: make(chan struct{}),
		pending: make(map[requestID]*pendingRequest),
		removed: make(map[uint64]bool), operations: make(map[string]membershipRecord),
		membershipEvents: make(chan struct{}, 1),
	}
	if sm, ok := cache.(ConfiguredStateMachine); ok {
		n.wireGroup = fmt.Sprintf("%s/fsm/%x/%d", cfg.GroupID, sha256.Sum256([]byte(sm.RaftConfig())), cfg.MaxWireBytes)
	}
	initial := make([]raft.Peer, 0, len(cfg.Peers))
	for _, p := range cfg.Peers {
		if resolver, ok := transport.(interface{ PeerAddress(uint64) string }); ok && p.RaftAddress == "" {
			p.RaftAddress = resolver.PeerAddress(p.ID)
		}
		if validator, ok := transport.(MembershipTransport); ok {
			if err := validator.ValidatePeer(p); err != nil {
				return nil, err
			}
		}
		n.peers[p.ID] = p
		data, _ := json.Marshal(p)
		if len(data) > 4096 {
			return nil, fmt.Errorf("resolved peer metadata exceeds 4096 bytes")
		}
		initial = append(initial, raft.Peer{ID: p.ID, Context: data})
		if p.ID != cfg.PeerID {
			n.outbound[p.ID] = make(chan outgoing, cfg.peerQueueSize())
		}
	}
	if !cfg.Join {
		if err := raw.Bootstrap(initial); err != nil {
			return nil, err
		}
	}
	n.publishKnown()
	n.publish(false, "")
	return n, nil
}

// Status returns the latest diagnostic snapshot, including in-progress apply.
func (n *Instance) Status() Status { return n.observed.Load().current() }

// HeartbeatStatus returns the snapshot from the end of a Raft owner iteration.
// It preserves the readiness observation used by Control Plane routing.
func (n *Instance) HeartbeatStatus() Status { return n.heartbeat.Load().status.current() }

// HeartbeatState returns the status and membership from the same owner iteration.
func (n *Instance) HeartbeatState() (Status, Membership) {
	snapshot := n.heartbeat.Load()
	return snapshot.status.current(), snapshot.membership.clone()
}

func (n *Instance) snapshot(running bool, lastError string) *Status {
	s := n.raw.BasicStatus()
	st := &Status{IdempotencyEnabled: n.idempotencyEnabled, IdempotencyClock: n.idempotencyClock,
		RegionID: n.cfg.RegionID, ShardID: n.cfg.ShardID, GroupID: n.cfg.GroupID, PeerID: n.cfg.PeerID,
		LastCheckpoint: n.lastCheckpoint, Role: s.RaftState.String(), Term: s.Term, LeaderID: s.Lead,
		CommitIndex: s.Commit, AppliedIndex: n.applied, SnapshotIndex: n.snapshotIndex, LastIndex: n.lastIndex,
		IsLearner: n.isLearner(n.cfg.PeerID), Member: n.isVoter(n.cfg.PeerID),
		Ready:   running && n.canServe() && !n.awaitingBootstrapCheckpoint() && s.Lead != 0 && n.applied >= s.Commit,
		Running: running, LastError: lastError, Recovering: n.recovering,
	}
	if st.Ready && s.RaftState != raft.StateLeader {
		st.Ready = n.leaderTerm == s.Term && n.leaderID == s.Lead && n.applied >= n.leaderCommit && !n.leaderUntil.IsZero()
		st.leaderUntil = n.leaderUntil
	}
	return st
}

// Expire even if the owner is blocked applying entries or restoring a snapshot.
func (s Status) current() Status {
	if !s.leaderUntil.IsZero() && !time.Now().Before(s.leaderUntil) {
		s.Ready = false
	}
	return s
}

func (n *Instance) publish(running bool, lastError string) {
	next := &heartbeatSnapshot{status: *n.snapshot(running, lastError)}
	if n.idempotencyEnabled {
		next.hasIdempotencyRecords = n.cache.(idempotencyStateMachine).HasIdempotencyRecords()
	}
	previous := n.heartbeat.Load()
	if previous != nil {
		next.membership = previous.membership
	}
	// Reuse membership between configuration or leadership changes.
	m := next.membership
	changed := previous == nil || m.Index != n.configIndex || m.Term != next.status.Term || m.LeaderID != next.status.LeaderID
	if changed {
		next.membership = n.membershipView()
	}
	n.heartbeat.Store(next)
	n.observed.Store(&next.status)
	if changed && next.status.Role == raft.StateLeader.String() && n.configIndex != 0 &&
		(previous == nil || m.Index != n.configIndex || m.LeaderID != n.cfg.PeerID) {
		select {
		case n.membershipEvents <- struct{}{}:
		default:
		}
	}
}

// MembershipEvents signals an applied configuration or a newly elected leader.
// The receiver reads Membership for the latest complete snapshot.
func (n *Instance) MembershipEvents() <-chan struct{} { return n.membershipEvents }

// Run blocks until ctx is cancelled, Close is called or a fatal apply error occurs.
// It must be called once. All send workers are joined before Run returns.
func (n *Instance) Run(ctx context.Context) (runErr error) {
	n.mu.Lock()
	if n.lifecycle != 0 {
		n.mu.Unlock()
		return fmt.Errorf("instance can only be run once")
	}
	n.lifecycle = 1
	n.mu.Unlock()
	workerCtx, cancel := context.WithCancel(ctx)
	n.workerCtx = workerCtx
	for peer, queue := range n.outbound {
		n.startSender(peer, queue)
	}
	defer func() {
		message := ""
		if runErr != nil {
			message = runErr.Error()
		}
		n.publish(false, message)
		cancel()
		n.workers.Wait()
		n.checkpointDone = nil
		n.staged = nil
		for id, p := range n.pending {
			p.reply <- result{err: unavailable("instance stopped; proposed writes may have committed")}
			delete(n.pending, id)
		}
		n.mu.Lock()
		n.lifecycle = 2
		close(n.done)
		n.mu.Unlock()
	}()
	if n.cfg.IdempotencyPolicy != "" {
		if prober, ok := n.transport.(idempotencyProber); ok {
			n.workers.Go(func() { n.maintainIdempotency(workerCtx, prober) })
		}
	}
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		if err := n.processReady(); err != nil {
			return err
		}
		// An image Raft did not accept in this iteration is released.
		n.staged = nil
		n.completeReads()
		n.publish(true, "")
		select {
		case <-ctx.Done():
			return nil
		case <-n.stop:
			return nil
		case <-ticker.C:
			if n.recovering {
				// Expire the leader lease for voting, but never start an election.
				n.raw.TickQuiesced()
			} else {
				n.raw.Tick()
			}
			n.expireRequests()
		case msg := <-n.incoming:
			m := msg.message
			// Membership and local-message checks happen in Step. A stale network
			// message rejected by the protocol does not fail the instance.
			if !n.known.Load().(map[uint64]bool)[m.From] {
				continue
			}
			if n.recovering {
				switch m.Type {
				case raftpb.MsgApp, raftpb.MsgTimeoutNow, raftpb.MsgSnap:
					continue
				case raftpb.MsgHeartbeat:
					// A heartbeat can commit a previously uncommitted local suffix.
					m.Commit = min(m.Commit, n.applied)
				}
			}
			if m.Type == raftpb.MsgHeartbeatResp {
				if s := n.raw.BasicStatus(); s.RaftState == raft.StateLeader && s.Term == m.Term {
					n.peerApplied[m.From] = m.Commit
					if m.Index != 0 {
						n.sendRequestedSnapshot(m.From, m.Term, m.Index)
					}
				}
				m.Index, m.Commit = 0, 0
			}
			if err := n.raw.Step(m); err != nil && err != raft.ErrStepPeerNotFound && err != raft.ErrProposalDropped {
				return err
			}
			if m.Type == raftpb.MsgApp || (m.Type == raftpb.MsgHeartbeat && m.Index != 0) {
				s := n.raw.BasicStatus()
				if m.Term == s.Term && m.From == s.Lead && s.RaftState == raft.StateFollower {
					if n.leaderTerm != s.Term || n.leaderID != s.Lead {
						n.leaderTerm, n.leaderID, n.leaderCommit = s.Term, s.Lead, 0
						n.leaderUntil = time.Time{}
					}
					commit := m.Commit
					if m.Type == raftpb.MsgHeartbeat {
						commit = m.Index
					}
					n.leaderCommit = max(n.leaderCommit, commit)
					// Concurrent Step calls can enqueue out of receipt order.
					if until := msg.receivedAt.Add(n.cfg.TickInterval * time.Duration(n.cfg.ElectionTicks)); until.After(n.leaderUntil) {
						n.leaderUntil = until
					}
				}
			}
		case offer := <-n.offers:
			offer.result <- n.beginStream(offer.message)
		case s := <-n.snapshots:
			// The placeholder was validated by ReceiveSnapshot. Raft decides whether
			// it is accepted; only then does the next Ready carry it for restore.
			n.staged = &s
			if n.cfg.StreamRecovery && !n.validStream(s.msg) {
				continue
			}
			if !n.known.Load().(map[uint64]bool)[s.msg.From] {
				continue
			}
			if err := n.raw.Step(s.msg); err != nil && err != raft.ErrStepPeerNotFound && err != raft.ErrProposalDropped {
				return err
			}
		case d := <-n.deliveries:
			if d.snapshot {
				delete(n.sendingImage, d.to)
			}
			if d.requested {
				continue
			}
			if d.err != nil {
				n.raw.ReportUnreachable(d.to)
			}
			if d.snapshot {
				state := raft.SnapshotFinish
				if d.err != nil {
					state = raft.SnapshotFailure
				}
				n.raw.ReportSnapshot(d.to, state)
			}
		case completed := <-n.checkpointDone:
			n.checkpointDone = nil
			if ctx.Err() != nil {
				return nil
			}
			if err := n.finishCheckpoint(completed); err != nil {
				return err
			}
			// Entries or membership changes may have accumulated while encoding.
			if err := n.maybeCheckpoint(); err != nil {
				return err
			}
		case r := <-n.requests:
			n.accept(r)
		}
	}
}

// Close is idempotent, also before Run. It waits for the owner loop and workers.
func (n *Instance) Close() error {
	n.stopOnce.Do(func() { close(n.stop) })
	n.mu.Lock()
	if n.lifecycle == 0 {
		n.lifecycle = 2
		close(n.done)
	}
	n.mu.Unlock()
	<-n.done
	return nil
}

// Step is the receiving transport boundary. It accepts only messages addressed
// to this peer from configured peers in this group, never local control messages.
func (n *Instance) Step(ctx context.Context, group string, data []byte) error {
	receivedAt := time.Now()
	if group != n.wireGroup {
		return status.Error(codes.InvalidArgument, "wrong Raft group or incompatible FSM configuration")
	}
	if int64(len(data)) > n.cfg.MaxWireBytes {
		return status.Error(codes.ResourceExhausted, "Raft message too large")
	}
	var m raftpb.Message
	if err := m.Unmarshal(data); err != nil {
		return status.Error(codes.InvalidArgument, "invalid Raft message")
	}
	known := n.known.Load().(map[uint64]bool)[m.From]
	if !known || m.From == n.cfg.PeerID || m.To != n.cfg.PeerID || raft.IsLocalMsg(m.Type) || m.Type == raftpb.MsgProp || m.Type == raftpb.MsgReadIndex {
		return status.Error(codes.InvalidArgument, "invalid Raft message source, target or type")
	}
	if m.Type == raftpb.MsgSnap {
		if m.Snapshot == nil {
			return status.Error(codes.InvalidArgument, "missing Raft snapshot")
		}
		if _, placeholder := snapshotImageID(m.Snapshot.Data); placeholder {
			return status.Error(codes.InvalidArgument, "snapshot image requires a snapshot stream")
		}
	}
	if !n.Status().Running {
		return unavailable("instance is not running")
	}
	select {
	case n.incoming <- incoming{message: m, receivedAt: receivedAt}:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-n.stop:
		return unavailable("instance stopping")
	case <-n.done:
		return unavailable("instance stopped")
	}
}

func (n *Instance) sendLoop(ctx context.Context, peer uint64, queue <-chan outgoing) {
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-queue:
			if m.image != nil {
				// A long transfer must not delay heartbeats and appends to the same
				// peer. Raft keeps at most one snapshot in flight per follower.
				n.workers.Add(1)
				go func() {
					defer n.workers.Done()
					n.deliver(ctx, peer, m)
				}()
				continue
			}
			n.deliver(ctx, peer, m)
		}
	}
}

func (n *Instance) deliver(ctx context.Context, peer uint64, m outgoing) {
	timeout, send := n.cfg.SendTimeout, func(ctx context.Context) error {
		return n.transport.Send(ctx, n.wireGroup, peer, m.data)
	}
	if m.snapshot {
		timeout = n.cfg.SnapshotSendTimeout
	}
	if m.image != nil {
		send = func(ctx context.Context) error {
			if t, ok := n.transport.(SnapshotTransport); ok {
				return t.SendSnapshot(ctx, n.wireGroup, peer, m.data, m.image)
			}
			data, err := n.inlineSnapshot(ctx, m)
			if err != nil {
				return err
			}
			return n.transport.Send(ctx, n.wireGroup, peer, data)
		}
	} else if t, ok := n.transport.(*HTTPTransport); m.snapshot && ok {
		send = func(ctx context.Context) error {
			return t.send(ctx, n.wireGroup, peer, m.data, t.snapshotClient)
		}
	}
	attempt, cancel := context.WithTimeout(ctx, timeout)
	err := send(attempt)
	cancel()
	if err != nil && ctx.Err() == nil && n.cfg.Observer != nil {
		n.cfg.Observer.RecordSendError()
		if o, ok := n.cfg.Observer.(interface{ RecordSnapshotSendError() }); m.snapshot && ok {
			o.RecordSnapshotSendError()
		}
	}
	select {
	case n.deliveries <- delivery{to: peer, snapshot: m.snapshot, requested: m.requested, err: err}:
	case <-ctx.Done():
	}
}

func (n *Instance) accept(r request) {
	if err := r.ctx.Err(); err != nil {
		r.reply <- result{err: status.FromContextError(err).Err()}
		return
	}
	if len(n.pending) >= n.cfg.MaxPending {
		r.reply <- result{err: errPendingFull}
		return
	}
	s := n.raw.BasicStatus()
	if !n.canServe() {
		r.reply <- result{err: unavailable("member is joining, a learner, removed or recovering")}
		return
	}
	if n.awaitingBootstrapCheckpoint() {
		r.reply <- result{err: unavailable("bootstrap checkpoint is not installed")}
		return
	}
	direct := r.op == opGet || r.op == opBatchGet
	read := direct || r.op == opReadOutbox || r.op == opProbeSnapshot || r.op == opBucketQuery || r.op == opBucketGet
	_, bucketed := n.cache.(BucketStateMachine)
	leaderRead := r.op == opBucketGet || (direct && !bucketed)
	if (direct && n.cfg.ReadMode == Local) || (leaderRead && n.cfg.ReadMode == LeaderLocal && s.RaftState == raft.StateLeader) {
		if s.Lead == 0 || n.applied < s.Commit {
			r.reply <- result{err: unavailable("replica is not ready")}
			return
		}
		message, err := decodeRequest(r.op, r.body())
		if err != nil {
			r.reply <- result{err: err}
			return
		}
		response, err := n.execute(message, r.borrow)
		r.reply <- result{message: response, err: err}
		return
	}
	if s.RaftState != raft.StateLeader {
		r.reply <- result{err: &NotLeaderError{LeaderID: s.Lead, Address: n.peers[s.Lead].Address, Term: s.Term}}
		return
	}
	if r.idempotent && !n.idempotencyEnabled {
		r.reply <- result{err: status.Error(codes.Unimplemented, "idempotency_v1 is disabled for this Raft Group")}
		return
	}
	prepared, err := n.prepareTTLWrite(r)
	if err != nil {
		r.reply <- result{err: err}
		return
	}
	r = prepared
	if n.sequence == math.MaxUint64 {
		r.reply <- result{err: status.Error(codes.ResourceExhausted, "proposal sequence exhausted")}
		return
	}
	n.sequence++
	var id requestID
	binary.BigEndian.PutUint64(id[:8], n.cfg.PeerID)
	binary.BigEndian.PutUint64(id[8:], n.sequence)
	n.pending[id] = &pendingRequest{request: r}
	if read || r.change != nil || r.op.maintenance() {
		n.pending[id].readStarted = time.Now()
		n.raw.ReadIndex(id[:])
	} else {
		putCommandHeader(r.data, r.op, id)
		if err := n.raw.Propose(r.data); err != nil {
			delete(n.pending, id)
			r.reply <- result{err: errProposalDropped}
		}
	}
}

func (n *Instance) expireRequests() {
	for id, p := range n.pending {
		if err := p.ctx.Err(); err != nil {
			p.reply <- result{err: status.FromContextError(err).Err()}
			delete(n.pending, id)
		}
	}
}

func (n *Instance) completeReads() {
	for id, p := range n.pending {
		if p.change != nil && n.completeMembership(id, p) {
			continue
		}
		if !p.readReady || p.readIndex > n.applied {
			continue
		}
		if p.change != nil {
			n.proposeMembership(id, p)
			continue
		}
		if p.op.maintenance() {
			n.proposeIdempotency(id, p)
			continue
		}
		message, err := decodeRequest(p.op, p.body())
		var response proto.Message
		if err == nil {
			response, err = n.execute(message, p.borrow)
		}
		p.reply <- result{message: response, err: err}
		delete(n.pending, id)
	}
}

func (n *Instance) observe(stage TimingStage, start time.Time) {
	if n.cfg.Observer != nil {
		n.cfg.Observer.ObserveDuration(stage, time.Since(start))
	}
}

func (n *Instance) processReady() error {
	for n.raw.HasReady() {
		rd := n.raw.Ready()
		var readStateAt time.Time
		if len(rd.ReadStates) > 0 {
			readStateAt = time.Now()
		}
		if !raft.IsEmptySnap(rd.Snapshot) {
			n.leaderUntil = time.Time{}
			n.observed.Store(n.snapshot(true, ""))
			started := time.Now()
			snap := rd.Snapshot
			err := n.restoreSnapshot(&snap)
			n.observe(StageRestore, started)
			if err != nil {
				return fmt.Errorf("restore checkpoint: %w", err)
			}
			if err := n.storage.ApplySnapshot(snap); err != nil {
				return err
			}
			n.applied, n.snapshotIndex, n.lastIndex = rd.Snapshot.Metadata.Index, rd.Snapshot.Metadata.Index, rd.Snapshot.Metadata.Index
			n.recovering = false
			n.conf = rd.Snapshot.Metadata.ConfState
			n.publishKnown()
		}
		if err := n.storage.Append(rd.Entries); err != nil {
			return err
		}
		if len(rd.Entries) > 0 {
			n.lastIndex = rd.Entries[len(rd.Entries)-1].Index
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			if err := n.storage.SetHardState(rd.HardState); err != nil {
				return err
			}
		}
		if n.recovering && len(rd.CommittedEntries) > 0 {
			return fmt.Errorf("committed entries during snapshot recovery")
		}
		if len(rd.CommittedEntries) > 0 {
			n.observed.Store(n.snapshot(true, ""))
		}
		// Marshal before handing data to workers; RawNode messages must not be
		// marshalled concurrently with subsequent Ready/Advance calls.
		for _, m := range rd.Messages {
			// Heartbeat Commit must stay capped at Match; etcd/raft v3.6 ignores heartbeat Index.
			if m.Type == raftpb.MsgHeartbeat {
				m.Index = n.raw.BasicStatus().Commit
			}
			// These two message types do not use Commit in etcd/raft v3.6.
			// Advertise applied state, not just replication progress (Match).
			if m.Type == raftpb.MsgHeartbeatResp {
				if n.recovering {
					n.requestSnapshot(&m)
				} else {
					m.Commit = n.applied
				}
			}
			if m.Type == raftpb.MsgSnap {
				if n.sendingImage[m.To] {
					n.raw.ReportSnapshot(m.To, raft.SnapshotFailure)
					continue
				}
				for _, id := range n.conf.Voters {
					if id != m.To && id != n.cfg.PeerID {
						m.Commit = max(m.Commit, n.peerApplied[id])
					}
				}
			}
			data, err := m.Marshal()
			if err != nil {
				return err
			}
			queue, ok := n.outbound[m.To]
			if !ok {
				// A joining member may not yet have applied the address record.
				n.raw.ReportUnreachable(m.To)
				continue
			}
			out := outgoing{data: data, snapshot: m.Type == raftpb.MsgSnap}
			if m.Type == raftpb.MsgSnap {
				if _, placeholder := snapshotImageID(m.Snapshot.Data); placeholder {
					// Never send a placeholder without its exact image.
					source := n.imageFor(m)
					if source == nil {
						n.raw.ReportSnapshot(m.To, raft.SnapshotFailure)
						continue
					}
					out.image, out.message = source.image, m
				}
			}
			select {
			case queue <- out:
				if out.snapshot {
					n.sendingImage[m.To] = true
				}
			default:
				if o, ok := n.cfg.Observer.(interface{ RecordQueueDrop(int) }); ok {
					o.RecordQueueDrop(len(data))
				}
				n.raw.ReportUnreachable(m.To)
				if m.Type == raftpb.MsgSnap {
					n.raw.ReportSnapshot(m.To, raft.SnapshotFailure)
				}
			}
		}
		for _, entry := range rd.CommittedEntries {
			if entry.Index <= n.applied {
				continue
			}
			if entry.Index != n.applied+1 {
				return fmt.Errorf("gap in committed entries")
			}
			switch entry.Type {
			case raftpb.EntryConfChange:
				var cc raftpb.ConfChange
				if err := cc.Unmarshal(entry.Data); err != nil {
					return err
				}
				n.conf = *n.raw.ApplyConfChange(cc)
				if len(cc.Context) != 0 {
					var peer Peer
					if err := json.Unmarshal(cc.Context, &peer); err != nil {
						return err
					}
					if err := n.installPeer(peer); err != nil {
						return err
					}
				}
				n.configIndex = entry.Index
				n.publishKnown()
			case raftpb.EntryConfChangeV2:
				if err := n.applyMembership(entry); err != nil {
					return err
				}
			case raftpb.EntryNormal:
				if len(entry.Data) > 0 {
					op, id, payload, err := decodeCommand(entry.Data)
					if err != nil {
						return err
					}
					started := time.Now()
					response, err := n.applyCommand(op, payload)
					n.observe(StageApply, started)
					if !expectedApplicationError(err) {
						return fmt.Errorf("apply entry %d: %w", entry.Index, err)
					}
					if p, ok := n.pending[id]; ok {
						p.reply <- result{message: response, err: err}
						delete(n.pending, id)
					}
				}
			default:
				return fmt.Errorf("unsupported membership entry")
			}
			n.applied = entry.Index
		}
		for _, state := range rd.ReadStates {
			if len(state.RequestCtx) != len(requestID{}) {
				return fmt.Errorf("invalid read correlation ID")
			}
			var id requestID
			copy(id[:], state.RequestCtx)
			if p := n.pending[id]; p != nil {
				if !p.readReady && n.cfg.Observer != nil {
					n.cfg.Observer.ObserveDuration(StageReadIndex, readStateAt.Sub(p.readStarted))
				}
				p.readReady, p.readIndex = true, state.Index
			}
		}
		n.raw.Advance(rd)
		if err := n.maybeCheckpoint(); err != nil {
			return err
		}
	}
	return nil
}
