package shardraft

import (
	"context"
	"fmt"
	"sync"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type endpoint struct {
	group string
	peer  uint64
}
type link struct {
	group    string
	from, to uint64
}

// MemoryNetwork delivers serialized messages between independent Instances.
// It shares neither caches nor Raft state. Cut supports bidirectional partitions.
type MemoryNetwork struct {
	mu      sync.RWMutex
	nodes   map[endpoint]*Instance
	blocked map[link]bool
}

func NewMemoryNetwork() *MemoryNetwork {
	return &MemoryNetwork{nodes: make(map[endpoint]*Instance), blocked: make(map[link]bool)}
}

func (m *MemoryNetwork) ValidatePeer(Peer) error { return nil }
func (m *MemoryNetwork) SetPeer(Peer) error      { return nil }

// Register is called before Run. Reusing a registered identity is rejected,
// including after Close: empty-state peer restarts are outside this PoC.
func (m *MemoryNetwork) Register(n *Instance) error {
	if n == nil {
		return fmt.Errorf("nil instance")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, registered := range m.nodes {
		if registered.cfg.GroupID == n.cfg.GroupID && registered.wireGroup != n.wireGroup {
			return fmt.Errorf("incompatible FSM configuration for group %s", n.cfg.GroupID)
		}
	}
	key := endpoint{n.wireGroup, n.cfg.PeerID}
	if _, exists := m.nodes[key]; exists {
		return fmt.Errorf("peer already registered")
	}
	m.nodes[key] = n
	return nil
}

func (m *MemoryNetwork) CheckLearner(_ context.Context, group string, peer Peer) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := m.nodes[endpoint{group, peer.ID}]
	if n == nil || !n.cfg.Join || !n.Status().Running {
		return status.Error(codes.FailedPrecondition, "expected a compatible running join peer")
	}
	return nil
}

func (m *MemoryNetwork) Cut(group string, a, b uint64, blocked bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, pair := range [][2]uint64{{a, b}, {b, a}} {
		key := link{group, pair[0], pair[1]}
		if blocked {
			m.blocked[key] = true
		} else {
			delete(m.blocked, key)
		}
	}
}

func (m *MemoryNetwork) Send(ctx context.Context, group string, to uint64, data []byte) error {
	var message raftpb.Message
	if err := message.Unmarshal(data); err != nil {
		return err
	}
	m.mu.RLock()
	n := m.nodes[endpoint{group, to}]
	blocked := n != nil && m.blocked[link{n.cfg.GroupID, message.From, to}]
	m.mu.RUnlock()
	if n == nil || blocked {
		return fmt.Errorf("peer unavailable")
	}
	return n.Step(ctx, group, data)
}

// SendSnapshot passes the same framed stream a real transport sends, through a
// pipe, so in-process clusters exercise the streaming receiver.
func (m *MemoryNetwork) SendSnapshot(ctx context.Context, group string, to uint64, data []byte, image SnapshotImage) error {
	var message raftpb.Message
	if err := message.Unmarshal(data); err != nil {
		return err
	}
	m.mu.RLock()
	n := m.nodes[endpoint{group, to}]
	blocked := n != nil && m.blocked[link{n.cfg.GroupID, message.From, to}]
	m.mu.RUnlock()
	if n == nil || blocked {
		return fmt.Errorf("peer unavailable")
	}
	body, length, err := snapshotBody(ctx, data, image)
	if err != nil {
		return err
	}
	defer body.Close()
	return n.ReceiveSnapshot(ctx, group, body, length)
}
