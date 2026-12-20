package node

import (
	"context"
	"slices"
	"strings"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/warmup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The catalog also contains prepared groups. Only initial owners have
// partitions in the warmup bundle, even after subsequent migrations.
func (n *Node) matchesLayout(cfg *cpconfig.Config) bool {
	count := cfg.PartitionCount
	top := n.agent.Topology()
	if n.cfg.BucketRouting != (top != nil) {
		return false
	}
	if top != nil {
		count = max(1, top.InitialShards)
		if count != max(1, n.cfg.InitialShards) {
			return false
		}
	}
	return n.bootstrapPartitionCount == 0 || n.bootstrapPartitionCount == count
}

// requireCacheRoute checks the last accepted topology before any client cache
// operation reaches Raft. One config observation governs the entire batch.
func (n *Node) requireCacheRoute(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var write bool
	switch info.FullMethod {
	case pb.CacheGateway_Put_FullMethodName, pb.CacheGateway_Delete_FullMethodName, pb.CacheGateway_BatchPut_FullMethodName:
		write = true
	case pb.CacheGateway_Get_FullMethodName, pb.CacheGateway_BatchGet_FullMethodName:
	default:
		return handler(ctx, req)
	}

	count := n.bootstrapPartitionCount
	if n.agent != nil {
		config := n.agent.Config()
		if config == nil {
			return nil, status.Error(codes.Unavailable, "storage node has not received its Control Plane configuration")
		}
		if !n.matchesLayout(config) {
			return nil, status.Error(codes.FailedPrecondition, "storage routing or bootstrap partition count differs from the Control Plane topology")
		}
		count = config.PartitionCount
		assignment, placed := config.Assignment(n.cfg.Region, n.cfg.ShardID)
		if !placed || (assignment.GroupID != "" && assignment.GroupID != n.cfg.GroupID) {
			return nil, status.Error(codes.FailedPrecondition, "storage node does not serve the assigned Raft group")
		}
		if write {
			if err := n.validateCacheWrite(config, assignment); err != nil {
				return nil, err
			}
		}
	} else if count == 0 {
		// Bundle learners get their count from CP. Only an ordinary standalone
		// node can assume a single partition without that configuration.
		if strings.HasPrefix(n.cfg.GroupID, warmup.GroupIDPrefix) {
			return nil, status.Error(codes.Unavailable, "storage node has no partition count for the warmup group")
		}
		count = 1
	}
	if n.cfg.ShardID >= count {
		return nil, status.Error(codes.FailedPrecondition, "storage node partition is outside the configured partition count")
	}

	validateKey := func(key string) error {
		if key == "" {
			return errEmptyKey
		}
		// The bucket FSM validates ownership and epoch at Raft apply time.
		if !n.cfg.BucketRouting && partition.Of(key, count) != n.cfg.ShardID {
			return status.Error(codes.FailedPrecondition, "cache key belongs to a different partition")
		}
		return nil
	}
	switch r := req.(type) {
	case interface{ GetKey() string }:
		if err := validateKey(r.GetKey()); err != nil {
			return nil, err
		}
	case *pb.BatchGetRequest:
		for _, item := range r.GetItems() {
			if err := validateKey(item.GetKey()); err != nil {
				return nil, err
			}
		}
	case *pb.BatchPutRequest:
		for _, item := range r.GetItems() {
			if err := validateKey(item.GetKey()); err != nil {
				return nil, err
			}
		}
	}
	return handler(ctx, req)
}

func (n *Node) validateCacheWrite(config *cpconfig.Config, assignment cpconfig.PartitionAssignment) error {
	if config.MasterRegion() != n.cfg.Region {
		return status.Error(codes.FailedPrecondition, "client writes require the master region")
	}
	node, assigned := config.NodeByID(n.cfg.NodeID)
	member := false
	if n.inst != nil {
		for _, peer := range n.inst.Membership().Members {
			if peer.ID == n.cfg.PeerID && peer.NodeID == n.cfg.NodeID && peer.Voter {
				member = true
				break
			}
		}
	} else {
		member = assigned && slices.Contains(assignment.ReplicaNodeIDs, n.cfg.NodeID)
	}
	if !member || (assigned && (node.Region != n.cfg.Region || node.State == cpconfig.NodeStateDraining)) {
		return status.Error(codes.FailedPrecondition, "storage node has no active placement for this partition")
	}
	return nil
}
