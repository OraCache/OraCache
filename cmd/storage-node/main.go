// storage-node runs one member of a single-shard Raft group with the
// versioned in-memory LRU store. State is memory only: a stopped node must not
// be restarted into a running group.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	cpb "github.com/OraCache/oracache/gen/controlplane/v1"
	"github.com/OraCache/oracache/internal/node"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type peerFlags []node.Peer

func (p *peerFlags) String() string { return fmt.Sprint(*p) }

// Set parses "id,node-id,client-grpc-address,raft-http-url".
func (p *peerFlags) Set(v string) error {
	parts := strings.SplitN(v, ",", 4)
	if len(parts) != 4 {
		return errors.New("want id,node-id,client-address,raft-url")
	}
	id, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil || id == 0 {
		return fmt.Errorf("invalid peer id %q", parts[0])
	}
	*p = append(*p, node.Peer{ID: id, NodeID: parts[1], ClientAddr: parts[2], RaftURL: parts[3]})
	return nil
}

func registerShardID(fs *flag.FlagSet, id *uint32) {
	fs.Func("shard-id", "partition index (default 0); set the matching -group-id on every member", func(value string) error {
		n, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid shard ID: %w", err)
		}
		if n >= uint64(partition.DefaultCount) {
			return fmt.Errorf("shard ID must be in [0,%d)", partition.DefaultCount)
		}
		*id = uint32(n)
		return nil
	})
}

func registerReplicationParallelism(fs *flag.FlagSet, parallelism *int) {
	fs.IntVar(parallelism, "replication-parallelism", 8, "maximum concurrent bucket deliveries through source ACK (0 or 1: serial; bucket routing only)")
}

func main() {
	var peers peerFlags
	var cfg node.Config
	registerShardID(flag.CommandLine, &cfg.ShardID)
	var readMode, staleVersionPolicy string
	flag.StringVar(&cfg.NodeID, "node-id", "", "Control Plane node ID, e.g. node-1")
	flag.StringVar(&cfg.Region, "region", "region-a", "region ID")
	flag.StringVar(&cfg.GroupID, "group-id", "region-a/shard-0/poc-1", "Raft group incarnation ID; identical on all members")
	flag.BoolVar(&cfg.BoundedReplication, "raft-bounded-replication", false, "limit outstanding Raft appends to four per peer and use 32 queue slots")
	flag.Uint64Var(&cfg.PeerID, "peer-id", 0, "this member's Raft ID")
	flag.BoolVar(&cfg.Join, "join", false, "join an existing group with a NEW peer ID; wait for AddLearner instead of bootstrapping")
	flag.StringVar(&cfg.BootstrapSnapshot, "bootstrap-snapshot", "", "Store checkpoint file for a new single-voter Raft group")
	flag.StringVar(&cfg.BootstrapSnapshotSHA256, "bootstrap-snapshot-sha256", "", "expected SHA-256 of the checkpoint from the warmup importer")
	flag.StringVar(&cfg.BootstrapManifest, "bootstrap-manifest", "", "local manifest for a partitioned snapshot bundle")
	flag.StringVar(&cfg.BootstrapGeneration, "bootstrap-generation", "", "expected generation of the partitioned snapshot bundle")
	flag.Var(&peers, "peer", "group member id,node-id,client-address,raft-url (repeat for every member, including this one)")
	flag.BoolVar(&cfg.Bidi, "storage-bidi", false, "accept internal Gateway GET/PUT streams")
	flag.StringVar(&cfg.GRPCAddr, "grpc-listen", "127.0.0.1:28091", "client gRPC listen address")
	flag.StringVar(&cfg.RaftAddr, "raft-listen", "127.0.0.1:28191", "Raft HTTP transport listen address")
	flag.StringVar(&cfg.CPAddr, "cp-addr", "", "Control Plane gRPC address; empty disables heartbeats")
	flag.DurationVar(&cfg.HeartbeatInterval, "heartbeat-interval", 0, "CP heartbeat interval (zero follows the Control Plane hint)")
	flag.StringVar(&readMode, "read-mode", "linearizable", "linearizable (leader ReadIndex), leader-local (possibly stale, including routed bucket Get), or local (any ready replica)")
	flag.IntVar(&cfg.Store.MaxVersions, "max-versions", 0, "versions kept per key (0: store default)")
	flag.StringVar(&staleVersionPolicy, "stale-version-policy", string(store.RejectStale), "IGNORE_STALE, REJECT_STALE or KEEP_HISTORY (same on all Raft members)")
	flag.Int64Var(&cfg.Store.MaxBytes, "max-bytes", 0, "store budget in bytes (0: 1280 MiB)")
	flag.IntVar(&cfg.TTLBufferCapacity, "ttl-buffer-capacity", 0, "maximum distinct keys in the TTL read observation buffer (0: default 4096)")
	flag.DurationVar(&cfg.TTL, "ttl", 0, "sliding key TTL in the master region (defaults to "+node.DefaultTTL.String()+")")
	flag.Int64Var(&cfg.MaxRaftWireBytes, "max-raft-wire-bytes", 0, "Raft message limit in bytes (0: 2 GiB)")
	flag.DurationVar(&cfg.TickInterval, "tick", 0, "Raft tick (0: default 100ms)")
	flag.IntVar(&cfg.ElectionTicks, "election-ticks", 0, "Raft election ticks (0: default 10)")
	flag.IntVar(&cfg.MaxPending, "raft-max-pending", 0, "maximum pending Raft requests (0: default 256)")
	flag.DurationVar(&cfg.RequestTimeout, "raft-request-timeout", 0, "timeout for Raft requests including membership changes (0: default 5s)")
	cfg.RetainEntries = flag.Uint64("retain-entries", shardraft.DefaultRetainEntries, "applied Raft entries to retain after compaction")
	flag.Uint64Var(&cfg.CompactEntries, "compact-entries", 0, "checkpoint threshold including retained entries; replaces snapshot-entries")
	storage := flag.String("snapshot-storage", "memory", "incoming Raft snapshots: memory or stream (release old arena early when safe; bucket routing only)")
	flag.Uint64Var(&cfg.SnapshotEntries, "snapshot-entries", 0, "applied entries between snapshots (0: default)")
	flag.DurationVar(&cfg.SnapshotSendTimeout, "raft-snapshot-timeout", 0, "timeout for sending a Raft snapshot (0: use the normal Raft send timeout)")
	flag.Func("replication-target-region", "enable outgoing replication to this region (repeat for every target)", func(region string) error {
		cfg.Replication.TargetRegions = append(cfg.Replication.TargetRegions, region)
		return nil
	})
	flag.StringVar(&cfg.Replication.SourceRegion, "replication-source-region", "", "accept incoming replication only from this region; reject client writes")
	flag.StringVar(&cfg.Replication.SourceGroupID, "replication-source-group", "", "exact source Raft group incarnation ID")
	flag.IntVar(&cfg.Replication.OutboxLimit, "replication-outbox-limit", 0, "maximum pending changes per shard (0: 10000); bucket routing rejects writes when full, fixed routing resyncs lagging replicas")
	flag.IntVar(&cfg.BucketOutboxBytesLimit, "replication-bucket-outbox-bytes-limit", 0, "maximum encoded outbox bytes per bucket (0: 512 KiB, max: 12 MiB; bucket routing only)")
	registerReplicationParallelism(flag.CommandLine, &cfg.ReplicationParallelism)
	flag.Int64Var(&cfg.Replication.OutboxBytesLimit, "replication-outbox-bytes-limit", 0, "maximum JSON outbox size per shard before lagging replicas need a snapshot (0: up to 128 MiB)")
	flag.IntVar(&cfg.Replication.ReadLagLimit, "replication-read-lag-limit", 0, "unacknowledged changes that suspend replica reads (0: half the outbox limit, at least 1)")
	flag.BoolVar(&cfg.Idempotency.Enabled, "idempotency-v1", false, "opt this member into Raft Group idempotency_v1")
	flag.Int64Var(&cfg.Idempotency.MaxBytes, "idempotency-max-bytes", 0, "replicated idempotency registry budget (0: 8 MiB)")
	flag.Parse()
	if cfg.TTLBufferCapacity < 0 {
		fmt.Fprintln(os.Stderr, "-ttl-buffer-capacity must be nonnegative")
		os.Exit(2)
	}
	if cfg.MaxPending < 0 {
		fmt.Fprintln(os.Stderr, "-raft-max-pending must be nonnegative")
		os.Exit(2)
	}
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected positional arguments")
		os.Exit(2)
	}
	cfg.Peers = peers
	switch *storage {
	case "memory":
	case "stream":
		cfg.StreamRecovery = true
	default:
		fmt.Fprintln(os.Stderr, "unknown -snapshot-storage")
		os.Exit(2)
	}
	cfg.Store.StaleVersionPolicy = store.StaleVersionPolicy(staleVersionPolicy)
	switch readMode {
	case "linearizable":
		cfg.ReadMode = shardraft.Linearizable
	case "leader-local":
		cfg.ReadMode = shardraft.LeaderLocal
	case "local":
		cfg.ReadMode = shardraft.Local
	default:
		fmt.Fprintln(os.Stderr, "unknown -read-mode")
		os.Exit(2)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg.Logger = logger

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if cfg.CPAddr != "" {
		initial, err := initialShards(ctx, cfg.CPAddr, cfg.NodeID)
		if err != nil {
			logger.Error("discover storage topology", "error", err)
			os.Exit(1)
		}
		cfg.BucketRouting, cfg.InitialShards = initial > 0, initial
	}
	n, err := node.New(cfg)
	if err != nil {
		logger.Error("configure node", "error", err)
		os.Exit(2)
	}
	if err := n.Run(ctx); err != nil {
		logger.Error("node stopped", "error", err)
		os.Exit(1)
	}
}

// The FSM and its checkpoint format must be fixed before Raft starts.
// GetConfig serves the catalog before the first storage heartbeat.
func initialShards(parent context.Context, address, nodeID string) (uint32, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableServiceConfig())
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	cfg, err := cpb.NewControlPlaneAPIClient(conn).GetConfig(ctx, &cpb.GetConfigRequest{
		NodeId: nodeID, Kind: cpb.AgentKind_AGENT_KIND_STORAGE_NODE,
	}, grpc.WaitForReady(true))
	if err != nil {
		return 0, err
	}
	if cfg.Config == nil {
		return 0, errors.New("cannot select storage routing mode before Control Plane publishes the initial catalog")
	}
	if cfg.Topology == nil {
		return 0, nil
	}
	return max(1, cfg.Topology.InitialShards), nil
}
