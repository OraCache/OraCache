package cpapi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/statestore"
	"github.com/OraCache/oracache/internal/warmup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Discovery is ephemeral. Only an explicit AddShard can publish a leader's
// reported membership. A restart before admission just requires fresh reports.
func (a *shardAdmin) observeCandidate(ctx context.Context, h statestore.Heartbeat) (bool, error) {
	if a.controller == nil || len(h.Partitions) != 1 {
		return false, nil
	}
	p := h.Partitions[0]
	a.mu.Lock()
	// Once the selection is sealed, a report belongs either to the published
	// catalog or to discovery again if the transaction failed. Never ack it
	// into a pending map that is about to be discarded.
	for p.PartitionID == a.next && a.publishing != nil {
		done := a.publishing
		a.mu.Unlock()
		select {
		case <-ctx.Done():
			return false, status.FromContextError(ctx.Err()).Err()
		case <-done:
		}
		a.mu.Lock()
	}
	defer a.mu.Unlock()
	if p.PartitionID < a.next {
		return false, nil
	}
	for node, old := range a.pending {
		if h.ReceivedAt.Sub(old.ReceivedAt) >= a.api.nodeTTL {
			delete(a.pending, node)
		}
	}
	if h.ReceivedAt.Before(a.pending[h.NodeID].ReceivedAt) {
		return true, nil
	}
	delete(a.pending, h.NodeID)
	m := p.Membership
	if p.Role == statestore.RaftRoleLeader && p.Ready && (p.LeaderID == "" || p.LeaderID == h.NodeID) &&
		m != nil && m.Region == h.Region && m.PartitionID == p.PartitionID && !m.Joint {
		a.pending[h.NodeID] = h
	}
	return true, nil
}

var noCandidates = status.Error(codes.Unavailable, "waiting for ready leaders for the next shard")

// Resolve all regions against one observation of the heartbeat cache. Never
// fill in a partial override or silently bind an ambiguous shard.
func (a *shardAdmin) resolveLocked(regions []cpconfig.Region, shard uint32, requested map[string]string) (map[string]statestore.Heartbeat, error) {
	if len(requested) != 0 && len(requested) != len(regions) {
		return nil, status.Error(codes.InvalidArgument, "one group per region is required")
	}
	if a.next != shard || a.publishing != nil {
		return nil, status.Error(codes.Unavailable, "shard catalog changed during discovery")
	}
	// Terms only order reports within the same Raft group.
	type leader struct {
		report   statestore.Heartbeat
		term     uint64
		conflict bool
	}
	choices := make(map[string]map[string]leader)
	for _, region := range regions {
		group := requested[region.ID]
		if len(requested) > 0 && (group == "" || strings.HasPrefix(group, warmup.GroupIDPrefix)) {
			return nil, status.Error(codes.InvalidArgument, "expected one new group per region outside the warmup generation")
		}
		if a.groups[group] != nil {
			return nil, status.Errorf(codes.AlreadyExists, "group %s already registered", group)
		}
		choices[region.ID] = make(map[string]leader)
	}
	now := a.api.clock.Now()
	found, ambiguous := false, false
	for _, h := range a.pending {
		p := h.Partitions[0]
		id := p.Membership.GroupID
		groups := choices[h.Region]
		if groups == nil || p.PartitionID != a.next || now.Sub(h.ReceivedAt) >= a.api.nodeTTL ||
			id == "" || strings.HasPrefix(id, warmup.GroupIDPrefix) || a.groups[id] != nil {
			continue
		}
		if group := requested[h.Region]; group != "" && group != id {
			continue
		}
		old, ok := groups[id]
		if !ok || p.Term >= old.term {
			groups[id] = leader{report: h, term: p.Term, conflict: ok && p.Term == old.term}
		}
		found = true
		ambiguous = ambiguous || len(groups) > 1
	}
	if !found && len(requested) == 0 {
		return nil, noCandidates
	}
	if ambiguous {
		var options []string
		for _, region := range regions {
			options = append(options, fmt.Sprintf("%s=%v", region.ID, slices.Sorted(maps.Keys(choices[region.ID]))))
		}
		return nil, status.Errorf(codes.FailedPrecondition, "multiple groups for shard %d: %s; specify --group for every region", a.next, strings.Join(options, ", "))
	}
	reports := make(map[string]statestore.Heartbeat)
	for _, region := range regions {
		for _, l := range choices[region.ID] {
			if !l.conflict {
				reports[region.ID] = l.report
			}
		}
		if _, ok := reports[region.ID]; !ok {
			return nil, status.Errorf(codes.Unavailable, "need one fresh ready leader for shard %d in %s", a.next, region.ID)
		}
	}
	return reports, nil
}

// GetCandidates is a read-only hint. Used and retired shard IDs cannot be
// allocated again. Prepared groups only need a fresh leader in each region.
func (a *shardAdmin) GetCandidates(ctx context.Context, _ *spb.GetCandidatesRequest) (*spb.GetCandidatesResponse, error) {
	if a.controller == nil {
		return nil, noCatalog
	}
	snap, err := a.api.store.LiveConfig(ctx, a.api.clock.Now().UTC(), a.api.nodeTTL)
	if err != nil || snap.Config == nil {
		return nil, status.Error(codes.Unavailable, "shard catalog unavailable")
	}
	top, err := a.controller.GetConfig(ctx, nil)
	if err != nil {
		return nil, err
	}
	cfg := snap.Config
	if err := cfg.ValidateTopology(top); err != nil {
		return nil, status.Error(codes.Unavailable, "shard catalog changed during discovery")
	}
	out := &spb.GetCandidatesResponse{Unavailable: make(map[string]string)}
	catalog := cfg.GroupsByShard()
	for shard := range cfg.PartitionCount {
		id := strconv.Itoa(int(shard))
		if top.LastOperationByShard[id] != "" || slices.Contains(top.Target, id) {
			continue
		}
		for _, region := range cfg.Regions {
			p, ok := cfg.Assignment(region.ID, shard)
			if !ok || !p.Ready || p.LeaderConflict {
				out.Unavailable[id] = fmt.Sprintf("waiting for a ready leader in %s", region.ID)
				break
			}
		}
		if out.Unavailable[id] == "" {
			out.Candidates = append(out.Candidates, &spb.AddShardRequest{ShardId: id, RaftGroupIdsByRegion: catalog[id]})
		}
	}
	if cfg.PartitionCount < cpconfig.DefaultPartitionCount {
		out.NextShardId = strconv.Itoa(int(cfg.PartitionCount))
		if req, _, err := a.prepareAddition(snap, nil); err == nil {
			out.Candidates = append(out.Candidates, req)
		} else if !errors.Is(err, noCandidates) {
			out.Unavailable[out.NextShardId] = status.Convert(err).Message()
		}
	}
	return out, nil
}

func (a *shardAdmin) addShard(ctx context.Context, req *spb.AddShardRequest) (*spb.Operation, error) {
	id, err := strconv.ParseUint(req.GetShardId(), 10, 32)
	if err != nil || strconv.FormatUint(id, 10) != req.GetShardId() || id >= uint64(cpconfig.DefaultPartitionCount) {
		return nil, status.Error(codes.InvalidArgument, "invalid shard ID")
	}
	shard := uint32(id)
	a.mu.Lock()
	next := a.next
	a.mu.Unlock()
	if shard < next {
		return a.controller.AddShard(ctx, req)
	}
	if shard != next {
		return nil, status.Errorf(codes.InvalidArgument, "next available shard ID is %d", next)
	}
	store, ok := a.api.store.(statestore.ShardPublisher)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "store cannot extend the catalog")
	}
	snap, err := a.api.store.Config(ctx)
	if err != nil || snap.Config == nil || snap.Config.PartitionCount != shard {
		return nil, status.Error(codes.Unavailable, "shard catalog unavailable or changed")
	}
	resolved, remotes, err := a.prepareAddition(snap, req.RaftGroupIdsByRegion)
	if err != nil {
		return nil, err
	}
	clients := make(map[string]sharding.Group)
	for id, g := range remotes {
		clients[id] = g
	}
	publish := func(ctx context.Context, prev int64, data []byte) ([]byte, int64, error) {
		got, rev, err := store.AppendShard(ctx, prev, data, snap.Config)
		if errors.Is(err, cpconfig.ErrInvalidConfig) {
			return nil, 0, status.Error(codes.InvalidArgument, err.Error())
		}
		if errors.Is(err, cpconfig.ErrStaleRevision) {
			return nil, 0, status.Error(codes.Aborted, err.Error())
		}
		return got, rev, err
	}
	var publishing chan struct{}
	op, err := a.controller.AddWithGroups(ctx, resolved, clients, func() (sharding.PublishShard, error) {
		var err error
		publishing, err = a.reserveAddition(snap.Config, shard, req.RaftGroupIdsByRegion)
		return publish, err
	})
	a.mu.Lock()
	if publishing != nil {
		a.publishing = nil
		close(publishing)
	}
	if err != nil || a.groups == nil {
		a.mu.Unlock()
		for _, g := range remotes {
			g.close()
		}
		return op, err
	}
	a.next = snap.Config.PartitionCount
	maps.Copy(a.groups, remotes)
	for node, h := range a.pending {
		if h.Partitions[0].PartitionID < a.next {
			delete(a.pending, node)
		}
	}
	a.mu.Unlock()
	return op, nil
}

// Inspect can outlive an election, a membership change or the TTL. Recheck
// the original selection (including automatic placement) and reserve it until
// the CAS outcome is known. A heartbeat refresh alone does not invalidate it.
func (a *shardAdmin) reserveAddition(cfg *cpconfig.Config, shard uint32, requested map[string]string) (chan struct{}, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	reports, err := a.resolveLocked(cfg.Regions, shard, requested)
	if err != nil {
		return nil, err
	}
	for _, m := range cfg.Memberships {
		if m.PartitionID != shard {
			continue
		}
		h := reports[m.Region]
		p := h.Partitions[0]
		assignment, _ := cfg.Assignment(m.Region, shard)
		if h.NodeID != assignment.LeaderNodeID || p.Term != m.Term || m.ReporterID != p.Membership.ReporterID ||
			!statestore.SameMembership(m, *p.Membership) {
			return nil, status.Errorf(codes.Unavailable, "leader or membership changed during inspection in %s, retry shard add", m.Region)
		}
	}
	a.publishing = make(chan struct{})
	return a.publishing, nil
}

// Extend only the caller's private config copy. Listing and admission share
// these checks, but only AddShard contacts leaders and publishes the plan.
func (a *shardAdmin) prepareAddition(snap statestore.Snapshot, requested map[string]string) (*spb.AddShardRequest, map[string]*remoteGroup, error) {
	cfg := snap.Config
	shard := cfg.PartitionCount
	a.mu.Lock()
	reports, err := a.resolveLocked(cfg.Regions, shard, requested)
	a.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	reserved := make(map[string]bool)
	for _, n := range cfg.Nodes {
		reserved[n.ID] = true
	}
	for _, m := range snap.AppliedMemberships {
		for _, peer := range m.Members {
			reserved[peer.NodeID] = true
		}
	}
	cfg.Revision++
	cfg.PartitionCount++
	resolved := &spb.AddShardRequest{ShardId: strconv.Itoa(int(shard)), RaftGroupIdsByRegion: make(map[string]string)}
	remotes := make(map[string]*remoteGroup)
	for _, region := range cfg.Regions {
		h := reports[region.ID]
		m := h.Partitions[0].Membership
		group := m.GroupID
		if remotes[group] != nil {
			return nil, nil, status.Error(codes.InvalidArgument, "expected distinct groups across regions")
		}
		assignment := cpconfig.PartitionAssignment{
			Region: region.ID, PartitionID: shard, GroupID: group, LeaderNodeID: h.NodeID, AddedRevision: cfg.Revision,
		}
		g := &remoteGroup{api: a.api, id: group, region: region.ID, partition: shard}
		for _, peer := range m.Members {
			if reserved[peer.NodeID] {
				return nil, nil, status.Errorf(codes.AlreadyExists, "node %s already serves a group", peer.NodeID)
			}
			reserved[peer.NodeID] = true
			if !peer.Voter {
				continue
			}
			if peer.PeerID == m.ReporterID && peer.NodeID == h.NodeID {
				g.candidate = peer.Address
			}
			cfg.Nodes = append(cfg.Nodes, cpconfig.Node{ID: peer.NodeID, Region: region.ID, Address: peer.Address, RaftAddress: peer.RaftAddress})
			assignment.ReplicaNodeIDs = append(assignment.ReplicaNodeIDs, peer.NodeID)
		}
		if g.candidate == "" {
			return nil, nil, status.Error(codes.FailedPrecondition, "candidate leader is not a voter")
		}
		cfg.Partitions = append(cfg.Partitions, assignment)
		report := *m
		report.Term = h.Partitions[0].Term
		cfg.Memberships = append(cfg.Memberships, report)
		resolved.RaftGroupIdsByRegion[region.ID], remotes[group] = group, g
	}
	// AppendShard stores these reports separately from the static voters.
	// Only a subsequent heartbeat can confirm readiness.
	if err := cfg.Validate(); err != nil {
		return nil, nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return resolved, remotes, nil
}
