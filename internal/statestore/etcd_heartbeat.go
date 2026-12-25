package statestore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/OraCache/oracache/internal/cpconfig"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func (s *EtcdStore) heartbeatPrefix() string { return s.prefix + "/heartbeats/" }

func (s *EtcdStore) heartbeatKey(nodeID string) string {
	return s.heartbeatPrefix() + base64.RawURLEncoding.EncodeToString([]byte(nodeID))
}

// UpsertHeartbeat implements Store. Only the status has a lease.
// Receipts persist while the node-region pair remains an eligible source.
func (s *EtcdStore) UpsertHeartbeat(ctx context.Context, heartbeat Heartbeat) (uint64, error) {
	if err := ValidateHeartbeat(heartbeat); err != nil {
		return 0, err
	}
	value, err := json.Marshal(heartbeat)
	if err != nil {
		return 0, fmt.Errorf("encode heartbeat: %w", err)
	}

	ctx, cancel := etcdContext(ctx)
	defer cancel()
	var leaseID clientv3.LeaseID
	for {
		state, err := s.readState(ctx, false)
		if err != nil {
			return 0, err
		}
		source := heartbeatSource{nodeID: heartbeat.NodeID, region: heartbeat.Region}
		sources := heartbeatSources(state.snapshot.Config, state.memberships)
		if !sources[source] {
			return state.snapshot.Revision, nil
		}
		updates, err := acceptedMemberships(state.snapshot.Config, state.memberships, heartbeat)
		if err != nil {
			return 0, err
		}
		if leaseID == 0 {
			lease, err := s.client.Grant(ctx, s.ttl)
			if err != nil {
				return 0, fmt.Errorf("grant etcd heartbeat lease: %w", err)
			}
			// The lease expires on its own, including when a prior lease is
			// superseded or a commit's outcome is unknown.
			leaseID = lease.ID
		}
		compares := []clientv3.Cmp{
			clientv3.Compare(clientv3.ModRevision(s.configKey()), "=", state.configMod),
			clientv3.Compare(clientv3.ModRevision(s.membershipsKey()), "=", state.membershipsMod),
			clientv3.Compare(clientv3.ModRevision(s.receiptsKey()), "=", state.receiptsMod),
		}
		ops := []clientv3.Op{clientv3.OpPut(s.heartbeatKey(heartbeat.NodeID), string(value), clientv3.WithLease(leaseID))}
		if len(updates) != 0 {
			for key, m := range updates {
				state.memberships[key] = m
			}
			op, err := putMemberships(s.membershipsKey(), state.memberships)
			if err != nil {
				return 0, err
			}
			ops = append(ops, op)
		}
		if len(updates) != 0 && heartbeat.Region == state.snapshot.Config.MasterRegion() {
			state.replicaReads = recordReplicaReads(
				state.snapshot.Config,
				state.replicaReads,
				heartbeat,
				updates,
			)
			op, err := putReplicaReads(s.replicaReadsKey(), state.replicaReads)
			if err != nil {
				return 0, err
			}
			compares = append(compares,
				clientv3.Compare(clientv3.ModRevision(s.replicaReadsKey()), "=", state.replicaReadsMod),
			)
			ops = append(ops, op)
		}
		sources = heartbeatSources(state.snapshot.Config, state.memberships)
		receiptsChanged := pruneReceipts(state.receipts, sources)

		if sources[source] {
			previous, received := state.receipts[heartbeat.NodeID]
			if !received || previous.Region != heartbeat.Region ||
				heartbeat.ReceivedAt.After(previous.ReceivedAt) {
				state.receipts[heartbeat.NodeID] = HeartbeatReceipt{NodeID: heartbeat.NodeID, Region: heartbeat.Region, ReceivedAt: heartbeat.ReceivedAt}
				receiptsChanged = true
			}
		}
		if receiptsChanged {
			op, err := putReceipts(s.receiptsKey(), state.receipts)
			if err != nil {
				return 0, err
			}
			ops = append(ops, op)
		}
		result, err := s.client.Txn(ctx).If(compares...).Then(ops...).Commit()
		if err != nil {
			return 0, fmt.Errorf("write etcd heartbeat: %w", err)
		}
		if result.Succeeded {
			return state.snapshot.Revision, nil
		}
	}
}

func putReceipts(key string, receipts map[string]HeartbeatReceipt) (clientv3.Op, error) {
	// A single document lets publication prune any number of departed pairs
	// atomically within etcd's per-transaction operation limit.
	value, err := json.Marshal(receipts)
	if err != nil {
		return clientv3.Op{}, fmt.Errorf("encode heartbeat receipts: %w", err)
	}
	return clientv3.OpPut(key, string(value)), nil
}

func pruneReceipts(receipts map[string]HeartbeatReceipt, sources map[heartbeatSource]bool) bool {
	changed := false
	for id, receipt := range receipts {
		source := heartbeatSource{nodeID: id, region: receipt.Region}
		if !sources[source] {
			delete(receipts, id)
			changed = true
		}
	}
	return changed
}

// Heartbeat implements Store. The status disappears when its lease expires.
func (s *EtcdStore) Heartbeat(ctx context.Context, nodeID string) (Heartbeat, bool, error) {
	ctx, cancel := etcdContext(ctx)
	defer cancel()
	result, err := s.client.Get(ctx, s.heartbeatKey(nodeID))
	if err != nil {
		return Heartbeat{}, false, fmt.Errorf("read etcd heartbeat: %w", err)
	}
	if len(result.Kvs) == 0 {
		return Heartbeat{}, false, nil
	}
	heartbeat, err := decodeEtcdHeartbeat(result.Kvs[0].Value)
	return heartbeat, err == nil, err
}

func decodeEtcdHeartbeat(value []byte) (Heartbeat, error) {
	var heartbeat Heartbeat
	if err := json.Unmarshal(value, &heartbeat); err != nil {
		return Heartbeat{}, fmt.Errorf("decode etcd heartbeat: %w", err)
	}
	return heartbeat, nil
}

// HeartbeatReceipts implements Store.
func (s *EtcdStore) HeartbeatReceipts(ctx context.Context) ([]HeartbeatReceipt, error) {
	ctx, cancel := etcdContext(ctx)
	defer cancel()
	state, err := s.readState(ctx, false)
	if err != nil {
		return nil, err
	}
	if state.snapshot.Config == nil {
		return nil, nil
	}
	receipts := make([]HeartbeatReceipt, 0, len(state.receipts))
	sources := heartbeatSources(state.snapshot.Config, state.memberships)
	for id, receipt := range state.receipts {
		if sources[heartbeatSource{nodeID: id, region: receipt.Region}] {
			receipts = append(receipts, receipt)
		}
	}
	return receipts, nil
}

// LiveConfig implements Store. Lease expiry is authoritative for liveness
// after a heartbeat from the current membership has been observed.
func (s *EtcdStore) LiveConfig(ctx context.Context, _ time.Time, ttl time.Duration) (Snapshot, error) {
	if ttl <= 0 {
		return Snapshot{}, fmt.Errorf("statestore: node TTL must be positive")
	}
	ctx, cancel := etcdContext(ctx)
	defer cancel()
	state, err := s.readState(ctx, true)
	if err != nil {
		return Snapshot{}, err
	}
	heartbeats := make(map[string]Heartbeat, len(state.heartbeats))
	for _, kv := range state.heartbeats {
		heartbeat, err := decodeEtcdHeartbeat(kv.Value)
		if err != nil {
			return Snapshot{}, err
		}
		heartbeats[heartbeat.NodeID] = heartbeat
	}

	view := projectLiveConfig(state.snapshot, state.memberships, func(node cpconfig.Node) replicaHeartbeat {
		receipt, recorded := state.receipts[node.ID]
		received := recorded && receipt.Region == node.Region
		heartbeat, hasLease := heartbeats[node.ID]
		return replicaHeartbeat{
			heartbeat: heartbeat,
			received:  received,
			live:      received && hasLease && heartbeat.Region == node.Region,
		}
	})
	applyReplicaReads(view.Config, state.replicaReads)
	return view, nil
}

func heartbeatSources(config *cpconfig.Config, memberships map[groupKey]cpconfig.GroupMembership) map[heartbeatSource]bool {
	sources := make(map[heartbeatSource]bool)
	if config == nil {
		return sources
	}

	assigned := make(map[string]bool)
	for _, assignment := range config.Partitions {
		for _, id := range assignment.ReplicaNodeIDs {
			assigned[id] = true
		}
	}
	for _, node := range config.Nodes {
		if !assigned[node.ID] {
			sources[heartbeatSource{nodeID: node.ID, region: node.Region}] = true
		}
	}

	for _, assignment := range config.Partitions {
		key := groupKey{region: assignment.Region, partition: assignment.PartitionID}
		if membership, ok := memberships[key]; ok {
			for _, member := range membership.Members {
				sources[heartbeatSource{
					nodeID: member.NodeID,
					region: membership.Region,
				}] = true
			}
			continue
		}
		for _, id := range assignment.ReplicaNodeIDs {
			node, ok := config.NodeByID(id)
			if ok && node.Region == assignment.Region {
				sources[heartbeatSource{nodeID: id, region: node.Region}] = true
			}
		}
	}
	return sources
}
