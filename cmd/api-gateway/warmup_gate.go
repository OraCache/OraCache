package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/gateway"
	"github.com/OraCache/oracache/internal/warmup"
)

const defaultWarmupReplicas = 3

func openClientListener(ctx context.Context, address string, poller *gateway.Poller, manifest warmup.Manifest, replicas int) (net.Listener, error) {
	if manifest.Generation != "" {
		if err := waitForWarmup(ctx, poller, manifest, replicas); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var listener net.ListenConfig
	return listener.Listen(ctx, "tcp", address)
}

// waitForWarmup installs the first complete view and leaves refreshes to the
// normal Gateway poller once the public listener is running.
func waitForWarmup(ctx context.Context, poller *gateway.Poller, manifest warmup.Manifest, replicas int) error {
	interval := poller.Interval
	if interval <= 0 {
		interval = gateway.DefaultPollInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		err := loadWarmupView(ctx, poller, manifest, replicas)
		if err == nil {
			return ctx.Err()
		}
		if poller.Logger != nil {
			poller.Logger.DebugContext(ctx, "cold warmup is waiting for readiness", "reason", err)
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return ctx.Err()
}

func loadWarmupView(ctx context.Context, poller *gateway.Poller, manifest warmup.Manifest, replicas int) error {
	timeout := poller.RPCTimeout
	if timeout <= 0 {
		timeout = gateway.DefaultRPCTimeout
	}
	rpcCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Always request the complete live view. A revision-only response cannot
	// establish readiness, even when a previous response had the same revision.
	response, err := poller.Client.GetConfig(rpcCtx, &controlplanev1.GetConfigRequest{
		NodeId: poller.NodeID,
		Kind:   controlplanev1.AgentKind_AGENT_KIND_GATEWAY,
	})
	if err != nil {
		return fmt.Errorf("get Control Plane live view: %w", err)
	}
	if response.GetConfig() == nil {
		return errors.New("Control Plane live view is unavailable")
	}
	if response.GetConfig().GetRevision() != response.GetRevision() {
		return errors.New("Control Plane live view revision does not match response")
	}
	cfg, err := cpconfig.FromProto(response.GetConfig())
	if err != nil {
		return fmt.Errorf("decode Control Plane live view: %w", err)
	}
	if err := checkWarmupTopology(cfg, response.Topology, manifest.Generation, manifest.PartitionCount, replicas); err != nil {
		return err
	}
	if err := poller.Router.ApplyTopology(cfg, response.Topology); err != nil {
		return fmt.Errorf("apply ready Control Plane live view: %w", err)
	}
	return nil
}

// checkWarmupView expects a validated Control Plane live view, which has an
// assignment for every Partition in every region in the desired topology.
func checkWarmupView(cfg *cpconfig.Config, generation string, partitionCount uint32, replicas int) error {
	return checkWarmupTopology(cfg, nil, generation, partitionCount, replicas)
}

func checkWarmupTopology(cfg *cpconfig.Config, top *spb.Topology, generation string, partitionCount uint32, replicas int) error {
	required := make(map[string]bool)
	if top != nil {
		if max(1, top.InitialShards) != partitionCount || cfg.PartitionCount < partitionCount {
			return errors.New("initial bucket owners do not match the warmup manifest")
		}
		for _, region := range top.Current {
			for _, route := range region.GetBuckets() {
				required[route.GetGroupId()] = true
			}
		}
	} else if cfg.PartitionCount != partitionCount {
		return fmt.Errorf("Control Plane config has %d Partitions, warmup manifest has %d", cfg.PartitionCount, partitionCount)
	}
	memberships := make(map[string]cpconfig.GroupMembership, len(cfg.Memberships))
	for _, group := range cfg.Memberships {
		memberships[group.GroupID] = group
	}
	master := cfg.MasterRegion()
	for _, assignment := range cfg.Partitions {
		groupID := assignment.GroupID
		if assignment.PartitionID < partitionCount && groupID != warmup.GroupID(generation, assignment.Region, assignment.PartitionID) {
			return fmt.Errorf("desired group for %s Partition %d does not match the warmup generation", assignment.Region, assignment.PartitionID)
		}
		if top != nil && !required[groupID] {
			continue // prepared or retired group
		}
		group, ok := memberships[groupID]
		if !ok || group.Region != assignment.Region || group.PartitionID != assignment.PartitionID || !group.Confirmed || group.Joint {
			return fmt.Errorf("%s Partition %d has no confirmed stable membership", assignment.Region, assignment.PartitionID)
		}
		if !assignment.Ready || !assignment.Readable || assignment.LeaderConflict ||
			assignment.ObservedTerm == 0 || assignment.ObservedTerm != group.Term ||
			(assignment.Region == master && !assignment.Writable) {
			return fmt.Errorf("%s Partition %d has no ready route in the confirmed term", assignment.Region, assignment.PartitionID)
		}
		readyVoters := 0
		reporterReady := false
		for _, member := range group.Members {
			if !member.Voter || !slices.Contains(assignment.ReadyReplicaNodeIDs, member.NodeID) {
				continue
			}
			node, ok := cfg.NodeByID(member.NodeID)
			if !ok || node.Region != assignment.Region || node.State != cpconfig.NodeStateReady || node.Address != member.Address {
				continue
			}
			readyVoters++
			reporterReady = reporterReady || (member.PeerID == group.ReporterID && member.NodeID == assignment.LeaderNodeID)
		}
		if !reporterReady || readyVoters < replicas {
			return fmt.Errorf("%s Partition %d has %d ready voters, need %d including its current leader", assignment.Region, assignment.PartitionID, readyVoters, replicas)
		}
	}
	return nil
}
