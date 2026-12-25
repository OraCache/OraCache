package statestore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/OraCache/oracache/internal/cpconfig"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const etcdOperationTimeout = 2 * time.Second

// EtcdStore stores Control Plane state in an etcd namespace. The caller owns
// the client and may share it with other users of the same etcd cluster.
type EtcdStore struct {
	client *clientv3.Client
	prefix string
	ttl    int64 // etcd grants leases in whole seconds
}

var _ Store = (*EtcdStore)(nil)

// NewEtcd constructs a Store rooted at prefix. Use the same prefix and nodeTTL
// across CP API instances that serve the same topology.
func NewEtcd(client *clientv3.Client, prefix string, nodeTTL time.Duration) (*EtcdStore, error) {
	prefix = strings.TrimRight(prefix, "/")
	switch {
	case client == nil:
		return nil, errors.New("statestore: etcd client is required")
	case !strings.HasPrefix(prefix, "/"):
		return nil, errors.New("statestore: etcd prefix must be an absolute, non-root namespace")
	case nodeTTL <= 0:
		return nil, errors.New("statestore: node TTL must be positive")
	}
	ttl := int64(nodeTTL / time.Second)
	if nodeTTL%time.Second != 0 {
		ttl++
	}
	return &EtcdStore{client: client, prefix: prefix, ttl: ttl}, nil
}

func (s *EtcdStore) configKey() string {
	return s.prefix + "/config/snapshot"
}
func (s *EtcdStore) shardsKey() string {
	return s.prefix + "/sharding/state"
}
func (s *EtcdStore) receiptsKey() string {
	return s.prefix + "/heartbeat-receipts"
}
func (s *EtcdStore) membershipsKey() string {
	return s.prefix + "/raft-memberships"
}
func (s *EtcdStore) replicaReadsKey() string {
	return s.prefix + "/replica-reads"
}

func etcdContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(clientv3.WithRequireLeader(ctx), etcdOperationTimeout)
}

// Only the transaction creating a new bucket catalog can authorize the
// initial map. Deleting a snapshot must never authorize a second bootstrap.
const initialMapMarker = "bootstrap"

// LoadShards returns the coordinator snapshot and its own CAS revision.
// Bucket moves never bump the bootstrap catalog revision.
func (s *EtcdStore) LoadShards(ctx context.Context) ([]byte, int64, error) {
	ctx, cancel := etcdContext(ctx)
	defer cancel()
	resp, err := s.client.Get(ctx, s.shardsKey())
	if err != nil || len(resp.Kvs) == 0 {
		return nil, 0, err
	}
	kv := resp.Kvs[0]
	if string(kv.Value) == initialMapMarker {
		return nil, kv.ModRevision, nil
	}
	if len(kv.Value) == 0 {
		return nil, 0, errors.New("empty sharding snapshot")
	}
	return kv.Value, kv.ModRevision, nil
}

// SaveShards returns the winning value even if a previous attempt committed
// and its response was lost. A missing key has revision zero.
func (s *EtcdStore) SaveShards(ctx context.Context, prev int64, data []byte) ([]byte, int64, error) {
	return s.saveShards(ctx, prev, data, nil)
}

func (s *EtcdStore) AppendShard(ctx context.Context, prev int64, data []byte, next *cpconfig.Config) ([]byte, int64, error) {
	if next == nil || len(data) == 0 {
		return nil, 0, cpconfig.ErrInvalidConfig
	}
	return s.saveShards(ctx, prev, data, next)
}

func (s *EtcdStore) saveShards(ctx context.Context, prev int64, data []byte, next *cpconfig.Config) ([]byte, int64, error) {
	if prev <= 0 {
		return nil, 0, errors.New("sharding snapshot requires an existing revision")
	}
	ctx, cancel := etcdContext(ctx)
	defer cancel()
	key := s.shardsKey()
	for {
		checks := []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(key), "=", prev)}
		ops := []clientv3.Op{clientv3.OpPut(key, string(data))}
		if next != nil {
			state, err := s.readState(ctx, false)
			if err != nil {
				return nil, 0, err
			}
			// Another publication (possibly our own lost reply) fences this
			// request. Return the winning shard record to resolve the outcome.
			if state.snapshot.Revision+1 != next.Revision {
				return s.LoadShards(ctx)
			}
			catalog, memberships, err := prepareShardAppend(state.snapshot.Config, next, state.memberships)
			if err != nil {
				return nil, 0, err
			}
			membershipOp, err := putMemberships(s.membershipsKey(), memberships)
			if err != nil {
				return nil, 0, err
			}
			value, err := json.Marshal(catalog)
			if err != nil {
				return nil, 0, err
			}
			checks = append(checks,
				clientv3.Compare(clientv3.ModRevision(s.configKey()), "=", state.configMod),
				clientv3.Compare(clientv3.ModRevision(s.membershipsKey()), "=", state.membershipsMod),
			)
			ops = append(ops, clientv3.OpPut(s.configKey(), string(value)), membershipOp)
		}
		resp, err := s.client.Txn(ctx).
			If(checks...).
			Then(ops...).
			Else(clientv3.OpGet(key)).Commit()
		if err != nil {
			return nil, 0, err
		}
		if resp.Succeeded {
			return data, resp.Header.Revision, nil
		}
		kvs := resp.Responses[0].GetResponseRange().Kvs
		if len(kvs) == 0 {
			return nil, 0, nil
		}
		if next != nil && kvs[0].ModRevision == prev {
			// A heartbeat can update memberships without changing the catalog.
			// Merge against the latest state instead of losing that update.
			continue
		}
		return kvs[0].Value, kvs[0].ModRevision, nil
	}
}

// Config implements Store.
func (s *EtcdStore) Config(ctx context.Context) (Snapshot, error) {
	ctx, cancel := etcdContext(ctx)
	defer cancel()
	// Storage nodes need the bootstrap catalog and the latest applied voters
	// at the same etcd revision, even if the catalog revision has not changed.
	state, err := s.readState(ctx, false)
	if err != nil {
		return Snapshot{}, err
	}
	for _, m := range state.memberships {
		state.snapshot.AppliedMemberships = append(state.snapshot.AppliedMemberships, m)
	}
	return state.snapshot, nil
}

// BootstrapConfig publishes config only when the namespace has no snapshot.
// A concurrent bootstrap or publisher may initialize the namespace first.
func (s *EtcdStore) BootstrapConfig(ctx context.Context, config *cpconfig.Config) error {
	if err := config.Validate(); err != nil {
		return err
	}
	value, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("encode bootstrap config: %w", err)
	}

	ctx, cancel := etcdContext(ctx)
	defer cancel()
	_, err = s.createConfig(ctx, config, value)
	return err
}

func (s *EtcdStore) createConfig(ctx context.Context, config *cpconfig.Config, value []byte) (bool, error) {
	checks := []clientv3.Cmp{clientv3.Compare(clientv3.CreateRevision(s.configKey()), "=", 0)}
	ops := []clientv3.Op{clientv3.OpPut(s.configKey(), string(value))}
	if config.BucketCount != 0 {
		checks = append(checks, clientv3.Compare(clientv3.CreateRevision(s.shardsKey()), "=", 0))
		ops = append(ops, clientv3.OpPut(s.shardsKey(), initialMapMarker))
	}
	resp, err := s.client.Txn(ctx).If(checks...).Then(ops...).
		Else(clientv3.OpGet(s.configKey(), clientv3.WithKeysOnly())).Commit()
	if err != nil {
		return false, fmt.Errorf("bootstrap etcd config: %w", err)
	}
	if !resp.Succeeded && len(resp.Responses[0].GetResponseRange().Kvs) == 0 {
		return false, errors.New("sharding state exists without a catalog")
	}
	return resp.Succeeded, nil
}

// ApplyConfig implements Store. It retries validation against the committed
// snapshot whenever another publisher wins the CAS.
func (s *EtcdStore) ApplyConfig(ctx context.Context, config *cpconfig.Config) error {
	if err := config.Validate(); err != nil {
		return err
	}
	value, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("encode config: %w", err)
	}

	ctx, cancel := etcdContext(ctx)
	defer cancel()
	for {
		state, err := s.readState(ctx, false)
		if err != nil {
			return err
		}
		if err := validateConfigTransition(state.snapshot, config); err != nil {
			return err
		}
		if state.snapshot.Config == nil && config.BucketCount != 0 {
			created, err := s.createConfig(ctx, config, value)
			if err != nil || created {
				return err
			}
			continue
		}

		compares := []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(s.configKey()), "=", state.configMod)}
		ops := []clientv3.Op{clientv3.OpPut(s.configKey(), string(value))}
		compares = append(compares,
			clientv3.Compare(clientv3.ModRevision(s.membershipsKey()), "=", state.membershipsMod),
		)

		membershipsPruned := false
		for key, m := range state.memberships {
			assignment, ok := config.Assignment(key.region, key.partition)
			if !ok || (assignment.GroupID != "" && assignment.GroupID != m.GroupID) {
				delete(state.memberships, key)
				membershipsPruned = true
			}
		}
		if membershipsPruned {
			op, err := putMemberships(s.membershipsKey(), state.memberships)
			if err != nil {
				return err
			}
			ops = append(ops, op)
		}
		compares = append(compares,
			clientv3.Compare(clientv3.ModRevision(s.replicaReadsKey()), "=", state.replicaReadsMod),
		)
		readsPruned := false
		for partition, decision := range state.replicaReads {
			assignment, ok := config.Assignment(config.MasterRegion(), partition)
			if !ok || assignment.Region != decision.region ||
				(assignment.GroupID != "" && assignment.GroupID != decision.groupID) {
				delete(state.replicaReads, partition)
				readsPruned = true
			}
		}
		if readsPruned {
			op, err := putReplicaReads(s.replicaReadsKey(), state.replicaReads)
			if err != nil {
				return err
			}
			ops = append(ops, op)
		}
		sources := heartbeatSources(config, state.memberships)
		pruned := pruneReceipts(state.receipts, sources)
		if pruned {
			op, err := putReceipts(s.receiptsKey(), state.receipts)
			if err != nil {
				return err
			}
			ops = append(ops, op)
		}
		// A heartbeat may record a receipt for a departing node between the
		// read and the commit, even when no receipt needed pruning at the read.
		compares = append(compares, clientv3.Compare(clientv3.ModRevision(s.receiptsKey()), "=", state.receiptsMod))
		result, err := s.client.Txn(ctx).If(compares...).Then(ops...).Commit()
		if err != nil {
			return fmt.Errorf("publish etcd config: %w", err)
		}
		if result.Succeeded {
			return nil
		}
	}
}

func decodeEtcdConfig(kvs []*mvccpb.KeyValue) (Snapshot, error) {
	if len(kvs) == 0 {
		return Snapshot{}, nil
	}
	var config cpconfig.Config
	if err := json.Unmarshal(kvs[0].Value, &config); err != nil {
		return Snapshot{}, fmt.Errorf("decode etcd config: %w", err)
	}
	if err := config.Validate(); err != nil {
		return Snapshot{}, fmt.Errorf("validate etcd config: %w", err)
	}
	return Snapshot{Revision: config.Revision, Config: &config}, nil
}

type etcdState struct {
	snapshot        Snapshot
	configMod       int64
	receipts        map[string]HeartbeatReceipt
	receiptsMod     int64
	memberships     map[groupKey]cpconfig.GroupMembership
	membershipsMod  int64
	replicaReads    map[uint32]replicaReadDecisions
	replicaReadsMod int64
	heartbeats      []*mvccpb.KeyValue
}

// readState reads the requested keys at one etcd revision. Independent reads
// could combine old topology with observations recorded for a newer topology.
func (s *EtcdStore) readState(ctx context.Context, live bool) (etcdState, error) {
	ops := []clientv3.Op{clientv3.OpGet(
		s.configKey()),
		clientv3.OpGet(s.receiptsKey()),
		clientv3.OpGet(s.membershipsKey()),
		clientv3.OpGet(s.replicaReadsKey()),
	}
	if live {
		ops = append(ops, clientv3.OpGet(s.heartbeatPrefix(), clientv3.WithPrefix()))
	}
	response, err := s.client.Txn(ctx).Then(ops...).Commit()
	if err != nil {
		return etcdState{}, fmt.Errorf("read etcd control plane state: %w", err)
	}
	config := response.Responses[0].GetResponseRange().Kvs
	snapshot, err := decodeEtcdConfig(config)
	if err != nil {
		return etcdState{}, err
	}
	state := etcdState{
		snapshot:     snapshot,
		receipts:     make(map[string]HeartbeatReceipt),
		memberships:  make(map[groupKey]cpconfig.GroupMembership),
		replicaReads: make(map[uint32]replicaReadDecisions),
	}
	if len(config) != 0 {
		state.configMod = config[0].ModRevision
	}
	if receipts := response.Responses[1].GetResponseRange().Kvs; len(receipts) != 0 {
		if err := json.Unmarshal(receipts[0].Value, &state.receipts); err != nil {
			return etcdState{}, fmt.Errorf("decode etcd heartbeat receipts: %w", err)
		}
		if state.receipts == nil {
			return etcdState{}, errors.New("decode etcd heartbeat receipts: expected an object")
		}
		state.receiptsMod = receipts[0].ModRevision
	}
	if memberships := response.Responses[2].GetResponseRange().Kvs; len(memberships) != 0 {
		var groups []cpconfig.GroupMembership
		if err := json.Unmarshal(memberships[0].Value, &groups); err != nil {
			return etcdState{}, fmt.Errorf("decode etcd raft memberships: %w", err)
		}
		if groups == nil {
			return etcdState{}, errors.New("decode etcd raft memberships: expected an array")
		}
		for _, m := range groups {
			key := groupKey{region: m.Region, partition: m.PartitionID}
			if m.GroupID == "" || m.Index == 0 || len(m.Members) == 0 {
				return etcdState{}, errors.New("decode etcd raft memberships: invalid group")
			}
			if _, exists := state.memberships[key]; exists {
				return etcdState{}, errors.New("decode etcd raft memberships: duplicate group")
			}
			state.memberships[key] = m
		}
		state.membershipsMod = memberships[0].ModRevision
	}
	if reads := response.Responses[3].GetResponseRange().Kvs; len(reads) != 0 {
		var document map[uint32]etcdReplicaReadDecision
		if err := json.Unmarshal(reads[0].Value, &document); err != nil {
			return etcdState{}, fmt.Errorf("decode etcd replica read decisions: %w", err)
		}
		if document == nil {
			return etcdState{}, errors.New("decode etcd replica read decisions: expected an object")
		}
		for partition, decision := range document {
			if decision.Region == "" || decision.GroupID == "" || decision.Paused == nil {
				return etcdState{}, errors.New("decode etcd replica read decisions: invalid decision")
			}
			state.replicaReads[partition] = replicaReadDecisions{
				region:  decision.Region,
				groupID: decision.GroupID,
				term:    decision.Term,
				index:   decision.Index,
				paused:  decision.Paused,
			}
		}
		state.replicaReadsMod = reads[0].ModRevision
	}
	if live {
		state.heartbeats = response.Responses[4].GetResponseRange().Kvs
	}
	return state, nil
}

func putMemberships(key string, memberships map[groupKey]cpconfig.GroupMembership) (clientv3.Op, error) {
	groups := make([]cpconfig.GroupMembership, 0, len(memberships))
	for _, m := range memberships {
		groups = append(groups, m)
	}
	value, err := json.Marshal(groups)
	if err != nil {
		return clientv3.Op{}, fmt.Errorf("encode etcd raft memberships: %w", err)
	}
	return clientv3.OpPut(key, string(value)), nil
}

type etcdReplicaReadDecision struct {
	Region  string          `json:"region"`
	GroupID string          `json:"group_id"`
	Term    uint64          `json:"term"`
	Index   uint64          `json:"index"`
	Paused  map[string]bool `json:"paused"`
}

func putReplicaReads(key string, decisions map[uint32]replicaReadDecisions) (clientv3.Op, error) {
	document := make(map[uint32]etcdReplicaReadDecision, len(decisions))
	for partition, decision := range decisions {
		document[partition] = etcdReplicaReadDecision{
			Region:  decision.region,
			GroupID: decision.groupID,
			Term:    decision.term,
			Index:   decision.index,
			Paused:  decision.paused,
		}
	}
	value, err := json.Marshal(document)
	if err != nil {
		return clientv3.Op{}, fmt.Errorf("encode etcd replica read decisions: %w", err)
	}
	return clientv3.OpPut(key, string(value)), nil
}
