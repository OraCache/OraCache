package statestore

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/OraCache/oracache/internal/cpconfig"
)

// MemoryStore — in-memory Store для CP Phase 1 и тестов.
//
// Рестарт CP API теряет heartbeat и последний config snapshot.
// OpenMemory can checkpoint the applied Raft membership independently.
// В production должен использоваться etcd-backed StateStore, описанный в
// docs/architecture/ARCHITECTURE.md §7.1.
//
// TODO(phase-3): заменить на etcd-backed Store, сохранив стабильную границу API.
type MemoryStore struct {
	mu                 sync.RWMutex
	heartbeats         map[string]Heartbeat
	memberships        map[groupKey]cpconfig.GroupMembership
	replicaReads       map[uint32]replicaReadDecisions
	membershipFile     string
	membershipVersion  uint64
	checkpointMu       sync.Mutex
	checkpointVersion  uint64
	bootstrapDiscovery bool
	receipts           map[heartbeatSource]heartbeatReceiptTime // keys are the configured node-region pairs
	snapshot           Snapshot
}

type groupKey struct {
	region    string
	partition uint32
}

type heartbeatSource struct {
	nodeID string
	region string
}

type heartbeatReceiptTime struct {
	receivedAt time.Time
	received   bool
}

// NewMemory возвращает пустой in-memory store.
func NewMemory() *MemoryStore {
	return &MemoryStore{heartbeats: make(map[string]Heartbeat), memberships: make(map[groupKey]cpconfig.GroupMembership)}
}

// Validate every reported group before publishing any part of the heartbeat.
func (s *MemoryStore) UpsertHeartbeat(ctx context.Context, heartbeat Heartbeat) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := ValidateHeartbeat(heartbeat); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	updates, err := acceptedMemberships(s.snapshot.Config, s.memberships, heartbeat)
	if err != nil {
		return 0, err
	}
	for key, m := range updates {
		if m.Index > s.memberships[key].Index {
			s.membershipVersion++
		}
		s.memberships[key] = m
	}
	s.replicaReads = recordReplicaReads(s.snapshot.Config, s.replicaReads, heartbeat, updates)
	s.heartbeats[heartbeat.NodeID] = CloneHeartbeat(heartbeat)
	// Track receipt times by region independently of the routing heartbeat.
	source := heartbeatSource{nodeID: heartbeat.NodeID, region: heartbeat.Region}
	if previous, configured := s.receipts[source]; configured &&
		(!previous.received || heartbeat.ReceivedAt.After(previous.receivedAt)) {
		s.receipts[source] = heartbeatReceiptTime{receivedAt: heartbeat.ReceivedAt, received: true}
	}
	return s.snapshot.Revision, nil
}

// Heartbeat реализует Store.
func (s *MemoryStore) Heartbeat(ctx context.Context, nodeID string) (Heartbeat, bool, error) {
	if err := ctx.Err(); err != nil {
		return Heartbeat{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	heartbeat, ok := s.heartbeats[nodeID]
	if !ok {
		return Heartbeat{}, false, nil
	}
	return CloneHeartbeat(heartbeat), true, nil
}

// HeartbeatReceipts реализует Store.
func (s *MemoryStore) HeartbeatReceipts(ctx context.Context) ([]HeartbeatReceipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snapshot.Config == nil {
		return nil, nil
	}
	receipts := make([]HeartbeatReceipt, 0, len(s.snapshot.Config.Nodes))
	for _, node := range s.snapshot.Config.Nodes {
		if receipt := s.receipts[heartbeatSource{nodeID: node.ID, region: node.Region}]; receipt.received {
			receipts = append(receipts, HeartbeatReceipt{NodeID: node.ID, Region: node.Region, ReceivedAt: receipt.receivedAt})
		}
	}
	return receipts, nil
}

// Config реализует Store.
func (s *MemoryStore) Config(ctx context.Context) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := Snapshot{Revision: s.snapshot.Revision, Config: s.snapshot.Config.Clone()}
	for _, m := range s.memberships {
		out.AppliedMemberships = append(out.AppliedMemberships, m.Clone())
	}
	return out, nil
}

// ApplyConfig реализует Store.
func (s *MemoryStore) ApplyConfig(ctx context.Context, config *cpconfig.Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := config.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := validateConfigTransition(s.snapshot, config); err != nil {
		return err
	}
	s.publishConfig(config)
	return nil
}

func (s *MemoryStore) AppendShard(ctx context.Context, _ int64, _ []byte, next *cpconfig.Config) ([]byte, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if next == nil || s.snapshot.Revision+1 != next.Revision {
		return nil, 0, cpconfig.ErrStaleRevision
	}
	catalog, memberships, err := prepareShardAppend(s.snapshot.Config, next, s.memberships)
	if err != nil {
		return nil, 0, err
	}
	s.memberships = memberships
	s.membershipVersion++
	s.publishConfig(catalog)
	return nil, 0, nil
}

func (s *MemoryStore) publishConfig(config *cpconfig.Config) {
	for key, m := range s.memberships {
		if assignment, ok := config.Assignment(key.region, key.partition); !ok || (assignment.GroupID != "" && assignment.GroupID != m.GroupID) {
			delete(s.memberships, key)
			s.membershipVersion++
		}
	}
	for partition, report := range s.replicaReads {
		a, ok := config.Assignment(config.MasterRegion(), partition)
		if !ok || a.Region != report.region || (a.GroupID != "" && a.GroupID != report.groupID) {
			delete(s.replicaReads, partition)
		}
	}
	// Keep receipt times only for pairs present in both configurations.
	receipts := make(map[heartbeatSource]heartbeatReceiptTime, len(config.Nodes))
	for _, node := range config.Nodes {
		source := heartbeatSource{nodeID: node.ID, region: node.Region}
		receipts[source] = s.receipts[source]
	}
	s.receipts = receipts
	s.snapshot = Snapshot{Revision: config.Revision, Config: config.Clone()}
}

// LiveConfig реализует Store. Он строит представление конфигурации, в котором:
//   - нода без heartbeat свежее ttl помечается dead;
//   - нода с heartbeat, но без готовых partition-групп, помечается starting;
//   - лидер партиции берётся из последних heartbeat, если он жив и входит в реплики.
//
// Revision не меняется: liveness — это представление поверх неизменяемой
// топологии, а не новая revision конфигурации.
func (s *MemoryStore) LiveConfig(ctx context.Context, now time.Time, ttl time.Duration) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	if ttl <= 0 {
		return Snapshot{}, fmt.Errorf("statestore: node TTL must be positive")
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.liveConfigLocked(now, ttl), nil
}

func (s *MemoryStore) liveConfigLocked(now time.Time, ttl time.Duration) Snapshot {
	view := projectLiveConfig(s.snapshot, s.memberships, func(node cpconfig.Node) replicaHeartbeat {
		heartbeat, ok := s.heartbeats[node.ID]
		received := ok && heartbeat.Region == node.Region
		return replicaHeartbeat{
			heartbeat: heartbeat,
			received:  received,
			live:      received && now.Sub(heartbeat.ReceivedAt) <= ttl,
		}
	})
	applyReplicaReads(view.Config, s.replicaReads)
	view.BootstrapDiscovery = s.bootstrapDiscovery
	return view
}

type replicaReadDecisions struct {
	region, groupID string
	term, index     uint64
	paused          map[string]bool
}

// recordReplicaReads updates explicit master decisions.
// The caller owns decisions and must synchronize access to it.
func recordReplicaReads(config *cpconfig.Config, decisions map[uint32]replicaReadDecisions, heartbeat Heartbeat, accepted map[groupKey]cpconfig.GroupMembership) map[uint32]replicaReadDecisions {
	if config == nil || heartbeat.Region != config.MasterRegion() {
		return decisions
	}
	for _, p := range heartbeat.Partitions {
		m, ok := accepted[groupKey{heartbeat.Region, p.PartitionID}]
		if !ok || !p.Ready || len(p.ReplicaReads) == 0 {
			continue
		}
		previous := decisions[p.PartitionID]
		if previous.groupID == m.GroupID && (p.Term < previous.term || p.AppliedIndex < previous.index) {
			continue
		}
		if previous.groupID != m.GroupID {
			previous.paused = make(map[string]bool)
		}
		for region, pause := range p.ReplicaReads {
			if _, ok := config.Assignment(region, p.PartitionID); ok &&
				region != heartbeat.Region {
				previous.paused[region] = pause
			}
		}
		previous.region = heartbeat.Region
		previous.groupID = m.GroupID
		previous.term = p.Term
		previous.index = p.AppliedIndex

		if decisions == nil {
			decisions = make(map[uint32]replicaReadDecisions)
		}
		decisions[p.PartitionID] = previous
	}
	return decisions
}

// SameMembership compares Raft configurations independently of the reporting
// leader, term and member ordering.
func SameMembership(a, b cpconfig.GroupMembership) bool {
	if a.GroupID != b.GroupID || a.Region != b.Region || a.PartitionID != b.PartitionID || a.Index != b.Index || a.Joint != b.Joint {
		return false
	}
	ac, bc := append([]cpconfig.GroupMember(nil), a.Members...), append([]cpconfig.GroupMember(nil), b.Members...)
	slices.SortFunc(ac, func(x, y cpconfig.GroupMember) int {
		if x.PeerID < y.PeerID {
			return -1
		}
		if x.PeerID > y.PeerID {
			return 1
		}
		return 0
	})
	slices.SortFunc(bc, func(x, y cpconfig.GroupMember) int {
		if x.PeerID < y.PeerID {
			return -1
		}
		if x.PeerID > y.PeerID {
			return 1
		}
		return 0
	})
	ar, br := append([]uint64(nil), a.RemovedIDs...), append([]uint64(nil), b.RemovedIDs...)
	slices.Sort(ar)
	slices.Sort(br)
	return reflect.DeepEqual(ac, bc) && reflect.DeepEqual(ar, br)
}

// acceptedMemberships validates all reported groups before returning updates.
// It does not modify config, current, or heartbeat.
func acceptedMemberships(config *cpconfig.Config, current map[groupKey]cpconfig.GroupMembership, heartbeat Heartbeat) (map[groupKey]cpconfig.GroupMembership, error) {
	updates := make(map[groupKey]cpconfig.GroupMembership)
	for _, p := range heartbeat.Partitions {
		m := p.Membership
		if m == nil {
			continue
		}
		if p.Role != RaftRoleLeader || m.GroupID == "" || m.Index == 0 ||
			m.Region != heartbeat.Region || m.PartitionID != p.PartitionID ||
			m.ReporterID == 0 || len(m.Members) == 0 {
			return nil, fmt.Errorf("%w: invalid leader membership report", ErrInvalidHeartbeat)
		}
		if config == nil {
			return nil, fmt.Errorf("%w: missing topology", ErrInvalidHeartbeat)
		}
		assignment, ok := config.Assignment(m.Region, m.PartitionID)
		if !ok {
			return nil, fmt.Errorf("%w: unknown group assignment", ErrInvalidHeartbeat)
		}
		if assignment.GroupID != "" && assignment.GroupID != m.GroupID {
			return nil, fmt.Errorf("%w: group incarnation does not match topology", ErrMembershipConflict)
		}

		peerIDs, nodeIDs := map[uint64]bool{}, map[string]bool{}
		outgoingIDs := map[uint64]bool{}
		reporter := false
		for _, peer := range m.Members {
			if peer.PeerID == 0 || peer.NodeID == "" ||
				peer.Address == "" || peer.RaftAddress == "" ||
				peerIDs[peer.PeerID] || nodeIDs[peer.NodeID] ||
				(peer.Voter && peer.Learner) ||
				(!peer.Voter && !peer.Learner && !peer.OutgoingVoter) {
				return nil, fmt.Errorf("%w: invalid or duplicate member", ErrInvalidHeartbeat)
			}
			peerIDs[peer.PeerID], nodeIDs[peer.NodeID] = true, true
			outgoingIDs[peer.PeerID] = peer.OutgoingVoter
			if peer.PeerID == m.ReporterID && peer.NodeID == heartbeat.NodeID && peer.Voter {
				reporter = true
			}
		}
		if !reporter {
			return nil, fmt.Errorf("%w: reporter is not a voter", ErrInvalidHeartbeat)
		}

		removedIDs := map[uint64]bool{}
		for _, id := range m.RemovedIDs {
			if id == 0 || (peerIDs[id] && (!m.Joint || !outgoingIDs[id])) || removedIDs[id] {
				return nil, fmt.Errorf("%w: invalid or duplicate removed peer", ErrInvalidHeartbeat)
			}
			removedIDs[id] = true
		}

		key := groupKey{m.Region, m.PartitionID}
		if old, ok := current[key]; ok {
			if old.GroupID != m.GroupID {
				return nil, fmt.Errorf("%w: group incarnation changed", ErrMembershipConflict)
			}
			if m.Index < old.Index {
				continue
			}
			if m.Index == old.Index && !SameMembership(old, *m) {
				return nil, fmt.Errorf("%w: same index has different content", ErrMembershipConflict)
			}
			if m.Index == old.Index && p.Term < old.Term {
				continue
			}
		}

		copyOf := m.Clone()
		copyOf.Term = p.Term
		updates[key] = copyOf
	}
	return updates, nil
}

// applyReplicaReads restricts regional reads using explicit master decisions.
// It modifies the supplied live configuration.
func applyReplicaReads(config *cpconfig.Config, decisions map[uint32]replicaReadDecisions) {
	if config == nil {
		return
	}
	master := config.MasterRegion()
	for i := range config.Partitions {
		assignment := &config.Partitions[i]
		if assignment.Region == master {
			continue
		}
		paused, observed := decisions[assignment.PartitionID].paused[assignment.Region]
		assignment.ReplicationReadObserved = observed
		assignment.ReplicationReadPaused = paused
		assignment.Readable = assignment.Readable && observed && !paused
	}
}
