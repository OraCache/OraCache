// Package statestore определяет границу состояния Control Plane.
//
// EtcdStore сохраняет состояние между процессами CP API. MemoryStore
// предназначен для локального PoC и тестов.
package statestore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"time"

	"github.com/OraCache/oracache/internal/cpconfig"
)

// ErrInvalidHeartbeat возвращается для некорректных heartbeat. CP API
// отображает его в gRPC InvalidArgument.
var ErrInvalidHeartbeat = errors.New("oracache/statestore: invalid heartbeat")
var ErrMembershipConflict = errors.New("oracache/statestore: conflicting raft membership")

// ShardPublisher commits the new assignments, their leader-reported
// memberships and the first plan together. Only voters enter the catalog.
type ShardPublisher interface {
	AppendShard(ctx context.Context, prev int64, data []byte, next *cpconfig.Config) ([]byte, int64, error)
}

// RaftRole — локальная роль partition-группы. Она никогда не является глобальной
// ролью для всех регионов.
type RaftRole uint8

const (
	RaftRoleUnspecified RaftRole = iota
	RaftRoleFollower
	RaftRoleCandidate
	RaftRoleLeader
	RaftRoleLearner
)

func (r RaftRole) String() string {
	switch r {
	case RaftRoleFollower:
		return "follower"
	case RaftRoleCandidate:
		return "candidate"
	case RaftRoleLeader:
		return "leader"
	case RaftRoleLearner:
		return "learner"
	default:
		return "unspecified"
	}
}

// PartitionStatus — последнее полученное состояние одной локальной Raft-группы.
type PartitionStatus struct {
	PartitionID  uint32
	Role         RaftRole
	Term         uint64
	CommitIndex  uint64
	AppliedIndex uint64
	LeaderID     string
	Ready        bool
	LastError    string
	Membership   *cpconfig.GroupMembership
	ReplicaReads map[string]bool // explicit decisions from the master group leader
}

// Resources — последний полученный snapshot ёмкости ноды.
type Resources struct {
	CPUMillis     uint64
	MemoryBytes   uint64
	DiskFreeBytes uint64
}

// Heartbeat — полный snapshot локального региона, присланный CP Agent.
//
// ReceivedAt выставляется часами CP API. Liveness определяется этим временем
// в MemoryStore и наличием lease в EtcdStore. SentAt нужен для диагностики.
type Heartbeat struct {
	NodeID         string
	Region         string
	Instance       string
	SentAt         time.Time
	ReceivedAt     time.Time
	ConfigRevision uint64
	Partitions     []PartitionStatus
	Resources      Resources
}

// HeartbeatReceipt records when CP received the last heartbeat for a node in a region.
type HeartbeatReceipt struct {
	NodeID     string
	Region     string
	ReceivedAt time.Time
}

// Snapshot — неизменяемая revision конфигурации и её тело. Config равен nil,
// только когда в store ещё нет конфигурации (revision 0).
type Snapshot struct {
	Revision uint64
	Config   *cpconfig.Config
	// MissingReplicaHeartbeats indicates that some configured, non-draining replicas
	// have never reported to this store. It is only populated by LiveConfig.
	MissingReplicaHeartbeats bool
	// AppliedMemberships is the last accepted membership of each observed Raft
	// group, separate from the bootstrap assignments in both Config and LiveConfig.
	AppliedMemberships []cpconfig.GroupMembership
	// BootstrapDiscovery allows initial scrape targets for groups that have yet
	// to report. A restarted store with unknown membership must wait for Raft.
	BootstrapDiscovery bool
}

// Store — граница состояния Control Plane, используемая CP API. Production-
// реализация работает через etcd; MemoryStore существует только для Phase 1
// и тестов.
type Store interface {
	// UpsertHeartbeat сохраняет полный heartbeat snapshot и возвращает текущую
	// revision конфигурации. Heartbeat никогда не меняет revision конфигурации.
	UpsertHeartbeat(ctx context.Context, heartbeat Heartbeat) (uint64, error)

	// Heartbeat возвращает последний heartbeat ноды, если он ещё есть в store.
	Heartbeat(ctx context.Context, nodeID string) (Heartbeat, bool, error)

	// HeartbeatReceipts returns receipts recorded while each node-region pair was
	// continuously configured, including receipts older than the liveness TTL.
	HeartbeatReceipts(ctx context.Context) ([]HeartbeatReceipt, error)

	// Config возвращает текущий неизменяемый snapshot. Возвращённый Config —
	// независимая копия; вызывающий код не должен менять через него состояние store.
	Config(ctx context.Context) (Snapshot, error)

	// LiveConfig возвращает snapshot с актуальным live-состоянием нод и лидеров.
	// Revision остаётся revision топологии: liveness не создаёт новую конфигурацию.
	// MemoryStore использует now и ttl, EtcdStore читает status с активным lease.
	LiveConfig(ctx context.Context, now time.Time, ttl time.Duration) (Snapshot, error)

	// ApplyConfig публикует новую revision конфигурации. Revision должна расти,
	// а число партиций — не меняться.
	ApplyConfig(ctx context.Context, config *cpconfig.Config) error
}

// CloneHeartbeat возвращает глубокую копию для передачи между goroutine.
func CloneHeartbeat(h Heartbeat) Heartbeat {
	h.Partitions = append([]PartitionStatus(nil), h.Partitions...)
	for i := range h.Partitions {
		h.Partitions[i].ReplicaReads = maps.Clone(h.Partitions[i].ReplicaReads)
		if m := h.Partitions[i].Membership; m != nil {
			copyOf := m.Clone()
			h.Partitions[i].Membership = &copyOf
		}
	}
	return h
}

// ValidateHeartbeat проверяет поля, на которые опирается store. CP API также
// валидирует транспортный уровень; это defense in depth для других вызывающих.
func ValidateHeartbeat(h Heartbeat) error {
	if h.NodeID == "" {
		return fmt.Errorf("%w: node_id is required", ErrInvalidHeartbeat)
	}
	if h.Region == "" {
		return fmt.Errorf("%w: region is required", ErrInvalidHeartbeat)
	}
	seen := make(map[uint32]struct{}, len(h.Partitions))
	for _, p := range h.Partitions {
		if p.PartitionID >= cpconfig.DefaultPartitionCount {
			return fmt.Errorf("%w: partition %d is outside [0,%d)", ErrInvalidHeartbeat, p.PartitionID, cpconfig.DefaultPartitionCount)
		}
		if _, ok := seen[p.PartitionID]; ok {
			return fmt.Errorf("%w: duplicate partition %d", ErrInvalidHeartbeat, p.PartitionID)
		}
		seen[p.PartitionID] = struct{}{}
	}
	return nil
}

// Split the candidate reports from the bootstrap catalog. Keep learners in
// the applied membership so a promoted learner can report the next election
// even if no former voter has sent a heartbeat since admission.
func prepareShardAppend(old, next *cpconfig.Config, current map[groupKey]cpconfig.GroupMembership) (*cpconfig.Config, map[groupKey]cpconfig.GroupMembership, error) {
	if err := next.Validate(); err != nil {
		return nil, nil, err
	}
	if old == nil || old.BucketCount == 0 || next.PartitionCount != old.PartitionCount+1 ||
		len(next.Nodes) <= len(old.Nodes) || len(next.Partitions) != len(old.Partitions)+len(old.Regions) ||
		len(next.Memberships) != len(old.Memberships)+len(old.Regions) {
		return nil, nil, cpconfig.ErrInvalidConfig
	}
	catalog := *next
	catalog.Memberships = next.Memberships[:len(old.Memberships)]
	prefix := catalog
	prefix.Revision, prefix.PartitionCount = old.Revision, old.PartitionCount
	prefix.Nodes = prefix.Nodes[:len(old.Nodes)]
	prefix.Partitions = prefix.Partitions[:len(old.Partitions)]
	if !reflect.DeepEqual(old.Clone(), prefix.Clone()) {
		return nil, nil, cpconfig.ErrInvalidConfig
	}
	memberships := maps.Clone(current)
	for _, m := range next.Memberships[len(old.Memberships):] {
		a, ok := catalog.Assignment(m.Region, m.PartitionID)
		if !ok || m.PartitionID != old.PartitionCount || a.AddedRevision != next.Revision || a.GroupID != m.GroupID || m.Joint {
			return nil, nil, cpconfig.ErrInvalidConfig
		}
		m.Confirmed = false
		memberships[groupKey{m.Region, m.PartitionID}] = m.Clone()
	}
	return &catalog, memberships, nil
}

func validateConfigTransition(current Snapshot, next *cpconfig.Config) error {
	if current.Config == nil {
		return nil
	}
	if next.Revision <= current.Revision {
		return fmt.Errorf("%w: have %d, got %d", cpconfig.ErrStaleRevision, current.Revision, next.Revision)
	}
	if next.PartitionCount != current.Config.PartitionCount {
		return fmt.Errorf("%w: have %d, got %d", cpconfig.ErrPartitionCountChanged, current.Config.PartitionCount, next.PartitionCount)
	}
	// Only AppendShard can grow the catalog. Bootstrap ownership and group
	// IDs stay fixed even when voters or addresses change.
	if next.InitialShards != current.Config.InitialShards || next.BucketCount != current.Config.BucketCount || next.BucketCount != 0 &&
		(next.MasterRegion() != current.Config.MasterRegion() ||
			!maps.EqualFunc(next.GroupsByShard(), current.Config.GroupsByShard(), maps.Equal[map[string]string, map[string]string])) {
		return fmt.Errorf("%w: bucket routing and prepared group IDs are immutable", cpconfig.ErrInvalidConfig)
	}
	for _, a := range next.Partitions {
		if old, _ := current.Config.Assignment(a.Region, a.PartitionID); a.AddedRevision != old.AddedRevision {
			return fmt.Errorf("%w: shard admission revision is immutable", cpconfig.ErrInvalidConfig)
		}
	}
	return nil
}
