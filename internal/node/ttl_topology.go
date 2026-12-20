package node

import (
	"slices"
	"strconv"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/ttl"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (n *Node) readBatchingActive() bool {
	if n.cfg.TTL <= 0 || n.cfg.Replication.SourceRegion != "" {
		return false
	}

	if n.agent != nil {
		cfg := n.agent.Config()
		if cfg == nil || cfg.MasterRegion() != n.cfg.Region {
			return false
		}
	}

	st := n.inst.Status()
	return st.Running && st.Ready && st.Role == "StateLeader"
}

func (n *Node) readOwner(key string) uint32 {
	if n.agent != nil {
		top := n.agent.Topology()
		if routes := top.GetCurrent()[n.cfg.Replication.SourceRegion].GetBuckets(); len(routes) == int(partition.DefaultCount) {
			id, _ := strconv.ParseUint(routes[partition.Of(key, partition.DefaultCount)].ShardId, 10, 32)
			return uint32(id)
		}
	}
	return n.cfg.ShardID
}

func (n *Node) resolveReadReportTarget(shard uint32) (ttl.Target, bool) {
	var target ttl.Target
	if n.cfg.Replication.SourceRegion == "" {
		if n.agent != nil {
			cfg := n.agent.Config()
			if cfg == nil || cfg.MasterRegion() != n.cfg.Region {
				return ttl.Target{}, false
			}
		}

		if n.inst == nil {
			return ttl.Target{}, false
		}
		membership := n.inst.Membership()
		if membership.GroupID != n.cfg.GroupID {
			return ttl.Target{}, false
		}

		target.Region = n.cfg.Region
		target.GroupID = n.cfg.GroupID

		seen := make(map[string]bool)
		addAddress := func(address string) {
			if address != "" && !seen[address] {
				seen[address] = true
				target.Addresses = append(target.Addresses, address)
			}
		}
		for _, member := range membership.Members {
			if member.ID == membership.LeaderID && member.Voter {
				addAddress(member.Address)
				break
			}
		}
		for _, member := range membership.Members {
			if member.Voter {
				addAddress(member.Address)
			}
		}

		return target, len(target.Addresses) > 0
	}

	if n.agent == nil {
		return ttl.Target{}, false
	}
	cfg := n.agent.Config()
	if cfg == nil || cfg.MasterRegion() != n.cfg.Replication.SourceRegion {
		return ttl.Target{}, false
	}

	target.Region = n.cfg.Replication.SourceRegion
	target.GroupID = n.cfg.Replication.SourceGroupID
	if target.GroupID == "" {
		return ttl.Target{}, false
	}

	assignment, ok := cfg.Assignment(target.Region, shard)
	if !ok {
		return ttl.Target{}, false
	}

	if n.cfg.BucketRouting {
		target.GroupID = assignment.GroupID
	} else if assignment.GroupID != "" && assignment.GroupID != target.GroupID {
		return ttl.Target{}, false
	}
	target.Addresses = n.groupAddresses(cfg, assignment, n.cfg.BucketRouting)
	return target, len(target.Addresses) > 0
}

func (n *Node) validateReadReportSource(r *spb.ReportReadsRequest) error {
	if r.SourceRegion == n.cfg.Region {
		if r.SourceGroupId != n.cfg.GroupID {
			return status.Error(codes.FailedPrecondition, "source group mismatch")
		}
		for _, member := range n.inst.Membership().Members {
			if member.NodeID == r.SourceNodeId && member.Voter {
				return nil
			}
		}
		return status.Error(codes.FailedPrecondition, "source is not a voting member")
	}

	if n.agent == nil {
		return status.Error(codes.FailedPrecondition, "remote read reports require CP discovery")
	}
	cfg := n.agent.Config()
	if cfg == nil {
		return status.Error(codes.Unavailable, "CP configuration is not available")
	}

	region, ok := cfg.RegionByID(r.SourceRegion)
	if !ok || region.Role != cpconfig.RegionRoleSlave {
		return status.Error(codes.FailedPrecondition, "source region is not a slave")
	}

	assignment, ok := cfg.Assignment(r.SourceRegion, r.ShardId)
	if !ok {
		return status.Error(codes.FailedPrecondition, "source shard is not assigned")
	}
	if assignment.GroupID == "" {
		return status.Error(codes.Unavailable, "source group identity is not yet known")
	}
	if assignment.GroupID != r.SourceGroupId {
		return status.Error(codes.FailedPrecondition, "source group mismatch")
	}

	if n.cfg.BucketRouting {
		if voters := n.agent.ReplicationTargets(r.SourceGroupId); voters != nil {
			if slices.Contains(voters.VoterNodeIds, r.SourceNodeId) {
				return nil
			}
			return status.Error(codes.FailedPrecondition, "source is not a voting member")
		}
	}
	if membership, ok := cfg.Membership(r.SourceRegion, r.ShardId); ok {
		if membership.GroupID != r.SourceGroupId {
			return status.Error(codes.FailedPrecondition, "source membership group mismatch")
		}
		for _, member := range membership.Members {
			if member.NodeID == r.SourceNodeId && member.Voter {
				return nil
			}
		}
		return status.Error(codes.FailedPrecondition, "source is not a voting member")
	}

	source, ok := cfg.NodeByID(r.SourceNodeId)
	if !ok || source.Region != r.SourceRegion {
		return status.Error(codes.FailedPrecondition, "source node region mismatch")
	}

	if !slices.Contains(assignment.ReplicaNodeIDs, r.SourceNodeId) {
		return status.Error(codes.FailedPrecondition, "source placement mismatch")
	}

	return nil
}
