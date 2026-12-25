// Package node is the application layer inside one storage-node process. It
// wraps the versioned store and one member of the shard Raft group:
// config and constructors, the client gRPC API delegating to shardraft, the
// HTTP Raft transport, the CP-agent heartbeat and lifecycle.
//
// There is deliberately no network hop between Raft and the store: Raft applies
// committed commands to the store in-process.
package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	membershipv1 "github.com/OraCache/oracache/gen/membership/v1"
	replicationv1 "github.com/OraCache/oracache/gen/replication/v1"
	bpb "github.com/OraCache/oracache/gen/sharding/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/bidi"
	"github.com/OraCache/oracache/internal/cpagent"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/replication"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/ttl"
	"github.com/OraCache/oracache/internal/warmup"
	"github.com/OraCache/oracache/shardraft"
	"go.etcd.io/raft/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const DefaultTTL = 5 * time.Minute

// Peer describes an initial member or a seed for a joining process. Bootstrap
// processes use identical lists; joining processes learn the committed registry.
type Peer struct {
	ID         uint64 // Raft ID, nonzero
	NodeID     string // Control Plane node ID, e.g. "node-1"
	ClientAddr string // client gRPC address as reachable by gateways (NOT_LEADER hint)
	RaftURL    string // Raft HTTP endpoint as reachable by the other members
}

type Config struct {
	Bidi     bool // expose the internal Gateway stream on the storage listener
	NodeID   string
	Region   string
	ShardID  uint32
	GroupID  string // identifies this incarnation of the group
	PeerID   uint64
	Peers    []Peer
	Join     bool               // Peers are seeds; start empty and wait for AddLearner.
	ReadMode shardraft.ReadMode // zero value: Linearizable

	BoundedReplication bool

	// Listen addresses; ignored when the matching Listener is supplied.
	GRPCAddr     string
	RaftAddr     string
	GRPCListener net.Listener
	RaftListener net.Listener

	// CPAddr enables the CP agent. Empty disables heartbeats.
	CPAddr             string
	InitialShards      uint32 // Number of groups owning buckets at bootstrap, zero defaults to one.
	BucketRouting      bool   // CP has published a bucket map for the prepared groups.
	HeartbeatInterval  time.Duration
	ConfigPullInterval time.Duration

	Store       store.Config
	Replication replication.Config
	Idempotency IdempotencyConfig
	// Bucket routing only. Zero selects serial sending and the default byte limit.
	ReplicationParallelism int
	BucketOutboxBytesLimit int
	// An operator-pinned Store checkpoint for the sole voter of a new group.
	BootstrapSnapshot       string
	BootstrapSnapshotSHA256 string
	// A local manifest and the pinned generation for partitioned bootstrap.
	BootstrapManifest   string
	BootstrapGeneration string
	TTL                 time.Duration
	TTLBufferCapacity   int // distinct read observations; zero uses ttl.DefaultBufferCapacity

	// Zero values select shardraft defaults.
	TickInterval        time.Duration
	ElectionTicks       int
	RequestTimeout      time.Duration
	MaxPending          int
	SnapshotEntries     uint64
	CompactEntries      uint64
	RetainEntries       *uint64
	StreamRecovery      bool
	MaxRaftWireBytes    int64
	SnapshotSendTimeout time.Duration

	Logger *slog.Logger
}

// Node is one storage-node module. Create with New, run with Run.
type Node struct {
	cfg     Config
	log     *slog.Logger
	store   *store.Store
	fixed   *StateMachine // only for fixed partition routing
	inst    *shardraft.Instance
	grpcLis net.Listener
	raftLis net.Listener
	httpSrv *http.Server
	grpcSrv *grpc.Server
	agent   *cpagent.Agent
	cpConn  *grpc.ClientConn
	httpCli *http.Client
	once    sync.Once
	senders []interface {
		Run(context.Context)
		Close()
	}
	bucketPending           atomic.Int64
	observeBucket           func(string, time.Duration, bool)
	ttlBatcher              *ttl.Batcher
	ttlExpirer              *ttl.Expirer
	reads                   *ttl.Buffer
	bootstrapPartitionCount uint32
}

// New validates the configuration, binds the listeners and builds the store and
// the Raft instance. It starts no goroutines; call Run.
func New(cfg Config) (*Node, error) {
	if cfg.ReplicationParallelism < 0 || cfg.ReplicationParallelism > int(partition.DefaultCount) {
		return nil, fmt.Errorf("node: replication parallelism must be between 0 and %d", partition.DefaultCount)
	}
	if cfg.BucketOutboxBytesLimit < 0 || cfg.BucketOutboxBytesLimit > sharding.MaxBucketOutboxBytes {
		return nil, fmt.Errorf("node: bucket outbox byte limit must be between 0 and %d", sharding.MaxBucketOutboxBytes)
	}
	if cfg.TTLBufferCapacity < 0 {
		return nil, errors.New("node: TTL buffer capacity must be nonnegative")
	}
	if cfg.TTLBufferCapacity == 0 {
		cfg.TTLBufferCapacity = ttl.DefaultBufferCapacity
	}
	if cfg.NodeID == "" || cfg.Region == "" || cfg.GroupID == "" {
		return nil, errors.New("node: node ID, region and group ID are required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.CPAddr != "" && cfg.ReadMode != shardraft.Linearizable && cfg.ReadMode != shardraft.LeaderLocal {
		return nil, errors.New("node: Control Plane integration requires leader reads")
	}
	if len(cfg.Replication.TargetRegions) != 0 && cfg.CPAddr == "" {
		return nil, errors.New("node: outgoing replication requires Control Plane discovery")
	}
	bootstrap := cfg.BootstrapManifest != "" || cfg.BootstrapSnapshot != ""
	if bootstrap && (cfg.Join || len(cfg.Peers) != 1) {
		return nil, errors.New("node: bootstrap snapshot requires a new single-voter group")
	}
	if (cfg.BootstrapSnapshot == "") != (cfg.BootstrapSnapshotSHA256 == "") {
		return nil, errors.New("node: bootstrap snapshot and SHA-256 must be set together")
	}
	if (cfg.BootstrapManifest == "") != (cfg.BootstrapGeneration == "") || (cfg.BootstrapManifest != "" && cfg.BootstrapSnapshot != "") {
		return nil, errors.New("node: provide a manifest with its generation, or a standalone snapshot with its SHA-256")
	}
	if strings.HasPrefix(cfg.GroupID, warmup.GroupIDPrefix) && !cfg.Join && cfg.BootstrapManifest == "" {
		return nil, errors.New("node: a warmup Raft group requires the manifest on its first voter")
	}
	if err := validateWarmupReplicationSource(cfg); err != nil {
		return nil, err
	}
	if limit := shardraft.CheckpointByteLimit(cfg.MaxRaftWireBytes); len(cfg.Replication.TargetRegions) != 0 && limit > 0 {
		// Leave room for the Store and metadata, including on shards with a
		// smaller transport limit.
		if cfg.Replication.OutboxBytesLimit == 0 {
			cfg.Replication.OutboxBytesLimit = min(replication.DefaultOutboxBytesLimit, max(1, limit/8))
		}
		if cfg.Replication.OutboxBytesLimit >= limit {
			return nil, errors.New("node: replication outbox byte limit must be below the Raft checkpoint limit")
		}
	}
	replState, err := replication.NewState(replication.StateOptions{
		Region: cfg.Region, ShardID: cfg.ShardID, GroupID: cfg.GroupID,
		Config: cfg.Replication,
	})
	if err != nil {
		return nil, err
	}
	cfg.Replication = replState.Config()
	rc := &cfg.Replication

	if cfg.BucketRouting {
		cfg.InitialShards = max(1, cfg.InitialShards)
		if len(rc.TargetRegions) > 1 || partition.DefaultCount%cfg.InitialShards != 0 {
			return nil, errors.New("node: bucket routing requires at most one target and an initial shard count dividing the bucket count")
		}
	}
	if cfg.TTL < 0 {
		return nil, errors.New("node: TTL must be nonnegative")
	}
	if rc.SourceRegion != "" {
		cfg.TTL = 0
	} else if cfg.TTL == 0 {
		cfg.TTL = DefaultTTL
	}

	n := &Node{cfg: cfg, log: cfg.Logger.With("node", cfg.NodeID)}

	raftPeers := make([]shardraft.Peer, 0, len(cfg.Peers))
	addrs := make(map[uint64]string, len(cfg.Peers))
	local := false
	for _, p := range cfg.Peers {
		if p.NodeID == "" || p.ClientAddr == "" || p.RaftURL == "" {
			return nil, fmt.Errorf("node: peer %d needs node ID, client address and raft URL", p.ID)
		}
		raftPeers = append(raftPeers, shardraft.Peer{ID: p.ID, Address: p.ClientAddr, NodeID: p.NodeID, RaftAddress: p.RaftURL})
		addrs[p.ID] = p.RaftURL
		if p.ID == cfg.PeerID && p.NodeID == cfg.NodeID {
			local = true
		}
	}
	if !local {
		return nil, fmt.Errorf("node: peer %d is not %q in the peer list", cfg.PeerID, cfg.NodeID)
	}

	if n.store, err = store.New(cfg.Store); err != nil {
		return nil, err
	}
	policy, registryBytes, err := cfg.Idempotency.policy(cfg.MaxRaftWireBytes, n.store.Config(), cfg.Replication, cfg.BucketRouting)
	if err != nil {
		return nil, err
	}
	if bootstrap {
		if err := n.restoreBootstrap(); err != nil {
			return nil, fmt.Errorf("node: restore bootstrap snapshot: %w", err)
		}
	}
	n.httpCli = &http.Client{Timeout: 2 * time.Second}
	transport, err := shardraft.NewHTTPTransport(addrs, n.httpCli)
	if err != nil {
		return nil, err
	}
	metrics := cpmetrics.NewRegistry()
	metrics.RegisterProcessCollectors()
	raftMetrics := newRaftMetrics(metrics.Prometheus(), n)
	observe := registerIdempotencyMetrics(metrics.Prometheus())
	n.reads = ttl.NewBuffer(cfg.TTLBufferCapacity)
	registerTTLBufferMetrics(metrics.Prometheus(), n.reads)
	var machine shardraft.StateMachine
	if cfg.BucketRouting {
		n.cfg.Idempotency.MaxBytes = registryBytes
		buckets := sharding.NewMachineWithBucketLimit(n.store, n.identity(), rc.OutboxLimit, cfg.BucketOutboxBytesLimit, &n.bucketPending)
		buckets.Bind(n.reads, observe, registerOutboxMetrics(metrics.Prometheus(), n))
		machine = buckets
	} else {
		n.fixed = newStateMachine(n.store, replState, n.reads)
		n.fixed.observeIdempotency = observe
		if cfg.MaxRaftWireBytes > 0 {
			n.fixed.snapshotLimit = uint64(cfg.MaxRaftWireBytes)
		}
		machine = n.fixed
		registerOutboxMetrics(metrics.Prometheus(), n)
	}
	n.inst, err = shardraft.NewInstance(shardraft.Config{
		BoundedReplication: cfg.BoundedReplication,
		RegionID:           cfg.Region, ShardID: cfg.ShardID, GroupID: cfg.GroupID,
		PeerID: cfg.PeerID, Peers: raftPeers, Join: cfg.Join, ReadMode: cfg.ReadMode,
		MaxPending:   cfg.MaxPending,
		TickInterval: cfg.TickInterval, ElectionTicks: cfg.ElectionTicks,
		RequestTimeout: cfg.RequestTimeout, SnapshotEntries: cfg.SnapshotEntries,
		CompactEntries: cfg.CompactEntries, RetainEntries: cfg.RetainEntries, StreamRecovery: cfg.StreamRecovery,
		MaxWireBytes:      cfg.MaxRaftWireBytes,
		IdempotencyPolicy: policy, IdempotencyBytes: registryBytes,
		SnapshotOnBootstrap: bootstrap,
		SnapshotSendTimeout: cfg.SnapshotSendTimeout,
		Observer:            raftMetrics,
		Logger:              &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
		TTL:                 cfg.TTL,
	}, machine, transport)
	if err != nil {
		return nil, err
	}
	var readOwner func(string) uint32
	if cfg.BucketRouting && rc.SourceRegion != "" {
		readOwner = n.readOwner
	}
	n.ttlBatcher, err = ttl.NewBatcher(ttl.BatcherOptions{
		NodeID:          cfg.NodeID,
		Region:          cfg.Region,
		GroupID:         cfg.GroupID,
		ShardID:         cfg.ShardID,
		TTL:             cfg.TTL,
		Buffer:          n.reads,
		Raft:            n.inst,
		Owner:           readOwner,
		ResolveTarget:   n.resolveReadReportTarget,
		CanApplyLocally: n.readBatchingActive,
		Logger:          n.log,
	})
	if err != nil {
		return nil, err
	}
	n.ttlExpirer, err = ttl.NewExpirer(ttl.ExpirerOptions{
		Raft:      n.inst,
		CanExpire: n.readBatchingActive,
		Logger:    n.log,
	})
	if err != nil {
		return nil, err
	}
	ttlReceiver, err := ttl.NewReceiver(ttl.ReceiverOptions{
		Region:         cfg.Region,
		GroupID:        cfg.GroupID,
		ShardID:        cfg.ShardID,
		Buffer:         n.reads,
		BucketRouting:  cfg.BucketRouting,
		CanAccept:      n.readBatchingActive,
		ValidateSource: n.validateReadReportSource,
	})
	if err != nil {
		return nil, err
	}

	if n.grpcLis, err = listener(cfg.GRPCListener, cfg.GRPCAddr); err != nil {
		return nil, err
	}
	if n.raftLis, err = listener(cfg.RaftListener, cfg.RaftAddr); err != nil {
		n.grpcLis.Close()
		return nil, err
	}

	if cfg.CPAddr != "" {
		n.cpConn, err = grpc.NewClient(cfg.CPAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableServiceConfig())
		if err != nil {
			n.grpcLis.Close()
			n.raftLis.Close()
			return nil, fmt.Errorf("node: control plane client: %w", err)
		}
		n.agent, err = cpagent.New(cpagent.Options{
			NodeID: cfg.NodeID, Region: cfg.Region, Instance: cfg.NodeID,
			Client: controlplanev1.NewControlPlaneAPIClient(n.cpConn), Statuses: n,
			HeartbeatInterval: cfg.HeartbeatInterval, ConfigPullInterval: cfg.ConfigPullInterval,
			Logger: n.log,
		})
		if err != nil {
			n.grpcLis.Close()
			n.raftLis.Close()
			n.cpConn.Close()
			return nil, err
		}
	}

	mux := http.NewServeMux()
	mux.Handle("/raft", n.inst.RaftHandler())
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/membership", n.membershipHTTP)
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			shardraft.Status
			NodeID      string
			Store       store.Config
			Replication replication.Config
		}{n.inst.Status(), n.cfg.NodeID, n.store.Config(), n.cfg.Replication})
	})
	n.httpSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	cacheMetrics := cpmetrics.CacheRPCInterceptor(metrics.Prometheus())
	n.grpcSrv = grpc.NewServer(grpc.MaxRecvMsgSize(16<<20), grpc.ChainUnaryInterceptor(
		cacheMetrics, n.requireCacheRoute, n.identifyProtectedResult,
	))
	// Direct GET borrows immutable bytes until gRPC marshals the response.
	gateway := &cacheServer{CacheGatewayServer: shardraft.GatewayServer(n.inst), n: n}
	if cfg.BucketRouting {
		bpb.RegisterBucketTransferServer(n.grpcSrv, &transferServer{n: n})
	}
	pb.RegisterCacheGatewayServer(n.grpcSrv, gateway)
	if cfg.Bidi {
		bidi.RegisterPipeServer(n.grpcSrv, &pipeServer{cache: gateway, intercept: n.cacheInterceptor(cacheMetrics)})
	}
	membershipv1.RegisterMembershipAdminServer(n.grpcSrv, &membershipServer{n: n})
	spb.RegisterReadBatchServiceServer(n.grpcSrv, ttlReceiver)
	if rc.SourceRegion != "" {
		var receiver replicationv1.ReplicationServiceServer = &replication.Receiver{Destination: n.inst}
		if cfg.BucketRouting {
			receiver = &bucketReceiver{Node: n}
		}
		replicationv1.RegisterReplicationServiceServer(n.grpcSrv, receiver)
	}
	for _, target := range rc.TargetRegions {
		if cfg.BucketRouting {
			sender := replication.NewBucketSender(&bucketSource{Node: n}, n.log)
			sender.Parallelism = cfg.ReplicationParallelism
			sender.ObserveDelivery = func(d time.Duration, ok bool) { n.observeBucket("delivery", d, ok) }
			n.senders = append(n.senders, sender)
			continue
		}
		sender, err := replication.NewSender(
			replicationSource{Instance: n.inst, machine: n.fixed},
			cfg.Region,
			target,
			cfg.GroupID,
			cfg.ShardID,
			func() []string { return n.replicationAddresses(target) },
			n.log,
		)
		if err != nil {
			n.shutdown()
			return nil, err
		}
		n.senders = append(n.senders, sender)
	}
	if bootstrap {
		if err := n.claimBootstrap(); err != nil {
			n.shutdown()
			return nil, fmt.Errorf("node: claim cold bootstrap: %w", err)
		}
	}
	return n, nil
}

func listener(l net.Listener, addr string) (net.Listener, error) {
	if l != nil {
		return l, nil
	}
	return net.Listen("tcp", addr)
}

// GRPCAddr and RaftAddr return the bound listen addresses.
func (n *Node) GRPCAddr() string { return n.grpcLis.Addr().String() }
func (n *Node) RaftAddr() string { return n.raftLis.Addr().String() }

// Status returns the real Raft status of this member.
func (n *Node) Status() shardraft.Status { return n.inst.Status() }

// Store exposes the local store for diagnostics and tests; callers must not
// mutate it, because only Raft apply may change replicated state.
func (n *Node) Store() *store.Store { return n.store }

// PartitionStatuses implements cpagent.StatusProvider with the actual status.
func (n *Node) PartitionStatuses(context.Context) ([]*controlplanev1.PartitionStatus, error) {
	s, m := n.inst.HeartbeatState()
	ready := s.Ready && s.Running
	if n.agent != nil {
		config := n.agent.Config()
		ready = ready && config != nil && n.matchesLayout(config) &&
			n.warmupReplicationReady(config)
	}
	ps := &controlplanev1.PartitionStatus{
		PartitionId:  s.ShardID,
		Role:         protoRole(s.Role),
		Term:         s.Term,
		CommitIndex:  s.CommitIndex,
		AppliedIndex: s.AppliedIndex,
		Ready:        ready,
	}
	if s.LeaderID != 0 {
		for _, member := range m.Members {
			if member.ID == s.LeaderID {
				ps.LeaderId = member.NodeID
				break
			}
		}
	}
	if s.IsLearner {
		ps.Role = controlplanev1.RaftRole_RAFT_ROLE_LEARNER
	}
	if s.Role == "StateLeader" && m.Index > 0 && len(m.Members) > 0 {
		wire := &controlplanev1.GroupMembership{GroupId: m.GroupID, Region: n.cfg.Region, PartitionId: s.ShardID, ReporterPeerId: n.cfg.PeerID, ConfigIndex: m.Index, Joint: m.Joint, RemovedIds: m.RemovedIDs}
		for _, peer := range m.Members {
			wire.Members = append(wire.Members, &controlplanev1.GroupMember{PeerId: peer.ID, NodeId: peer.NodeID, Address: peer.Address, RaftAddress: peer.RaftAddress, Voter: peer.Voter, Learner: peer.Learner, OutgoingVoter: peer.OutgoingVoter})
		}
		ps.Membership = wire
		for _, region := range n.cfg.Replication.TargetRegions {
			var paused bool
			if n.fixed != nil {
				paused = n.fixed.readPaused[region].Load()
			} else {
				paused = n.bucketPending.Load() >= int64(n.cfg.Replication.ReadLagLimit)
			}
			ps.ReplicaReads = append(ps.ReplicaReads, &controlplanev1.ReplicaReadStatus{
				Region: region, Paused: paused,
			})
		}
	}
	return []*controlplanev1.PartitionStatus{ps}, nil
}

func protoRole(role string) controlplanev1.RaftRole {
	switch role {
	case "StateLeader":
		return controlplanev1.RaftRole_RAFT_ROLE_LEADER
	case "StateFollower":
		return controlplanev1.RaftRole_RAFT_ROLE_FOLLOWER
	case "StateCandidate", "StatePreCandidate":
		return controlplanev1.RaftRole_RAFT_ROLE_CANDIDATE
	default:
		return controlplanev1.RaftRole_RAFT_ROLE_UNSPECIFIED
	}
}

// Run serves until ctx is cancelled or the Raft instance fails fatally, then
// shuts everything down. It returns the fatal error, if any. Run may be called
// once; a stopped node is never restarted into the group (no persistence).
func (n *Node) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	raftDone := make(chan error, 1)
	wg.Add(1)
	go func() { defer wg.Done(); raftDone <- n.inst.Run(ctx) }()
	serveErr := make(chan error, 2)
	go func() { serveErr <- n.grpcSrv.Serve(n.grpcLis) }()
	go func() { serveErr <- n.httpSrv.Serve(n.raftLis) }()
	if n.agent != nil {
		var readChanged <-chan struct{}
		if n.fixed != nil {
			readChanged = n.fixed.readChanged
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case <-n.inst.MembershipEvents():
					n.agent.TriggerHeartbeat()
				case <-readChanged:
					n.agent.TriggerHeartbeat()
				}
			}
		}()
		wg.Add(1)
		go func() { defer wg.Done(); _ = n.agent.Run(ctx) }()
	}
	for _, sender := range n.senders {
		wg.Go(func() {
			sender.Run(ctx)
		})
	}

	wg.Go(func() {
		n.ttlBatcher.Run(ctx)
	})
	wg.Go(func() {
		n.ttlExpirer.Run(ctx)
	})

	n.log.Info("storage node started", "grpc", n.GRPCAddr(), "raft", n.RaftAddr(), "peer_id", n.cfg.PeerID)

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-raftDone:
		raftDone <- runErr
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
			runErr = err
		}
	}
	n.shutdown()
	cancel()
	wg.Wait()
	if err := <-raftDone; err != nil && runErr == nil {
		runErr = err
	}
	return runErr
}

// Close stops the node; it is safe to call concurrently with Run and repeatedly.
func (n *Node) Close() { n.shutdown() }

func (n *Node) shutdown() {
	n.once.Do(func() {
		stopped := make(chan struct{})
		go func() { n.grpcSrv.GracefulStop(); close(stopped) }()
		select {
		case <-stopped:
		case <-time.After(2 * time.Second):
			n.grpcSrv.Stop()
		}
		_ = n.inst.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = n.httpSrv.Shutdown(ctx)
		_ = n.grpcLis.Close() // matters only if Run never started
		_ = n.raftLis.Close()
		n.httpCli.CloseIdleConnections()
		if n.cpConn != nil {
			_ = n.cpConn.Close()
		}
		for _, sender := range n.senders {
			sender.Close()
		}
	})
}

// Use the last observed voters, falling back to bootstrap addresses until
// the destination has reported its Raft membership.
func (n *Node) replicationAddresses(target string) []string {
	return n.replicationTargets(target, n.cfg.ShardID)
}

func (n *Node) replicationTargets(target string, shard uint32) []string {
	c := n.agent.Config()
	if c == nil || c.MasterRegion() != n.cfg.Region {
		return nil
	}
	r, ok := c.RegionByID(target)
	if !ok || r.Role != cpconfig.RegionRoleSlave {
		return nil
	}
	a, ok := c.Assignment(target, shard)
	if !ok {
		return nil
	}
	return n.groupAddresses(c, a, true)
}

// Replication and cross-region TTL reports use the same leader-first
// bootstrap list until CP has observed the group's actual voters.
func (n *Node) groupAddresses(c *cpconfig.Config, a cpconfig.PartitionAssignment, useVoters bool) []string {
	if useVoters {
		if voters := n.agent.ReplicationTargets(a.GroupID); voters != nil {
			return voters.Addresses
		}
	}
	var addresses []string
	seen := make(map[string]bool)
	for _, id := range append([]string{a.LeaderNodeID}, a.ReplicaNodeIDs...) {
		node, ok := c.NodeByID(id)
		if !ok || node.Region != a.Region || node.Address == "" || node.State == cpconfig.NodeStateDead || node.State == cpconfig.NodeStateDraining || seen[node.Address] {
			continue
		}
		seen[node.Address] = true
		addresses = append(addresses, node.Address)
	}
	return addresses
}
