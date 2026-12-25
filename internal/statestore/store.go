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
	"time"

	"github.com/OraCache/oracache/internal/cpconfig"
)

// ErrInvalidHeartbeat возвращается для некорректных heartbeat. CP API
// отображает его в gRPC InvalidArgument.
var ErrInvalidHeartbeat = errors.New("oracache/statestore: invalid heartbeat")
var ErrMembershipConflict = errors.New("oracache/statestore: conflicting raft membership")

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
	// The coordinator is bound to the prepared groups at bootstrap. Voters
	// and addresses may change, but a new catalog cannot inherit their data.
	if next.InitialShards != current.Config.InitialShards || next.BucketCount != current.Config.BucketCount || next.BucketCount != 0 &&
		(next.MasterRegion() != current.Config.MasterRegion() ||
			!maps.EqualFunc(next.GroupsByShard(), current.Config.GroupsByShard(), maps.Equal[map[string]string, map[string]string])) {
		return fmt.Errorf("%w: bucket routing and prepared group IDs are immutable", cpconfig.ErrInvalidConfig)
	}
	return nil
}
