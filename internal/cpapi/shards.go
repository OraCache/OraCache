package cpapi

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/warmup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// The bootstrap assignments remain the catalog of groups. Bucket ownership has
// a separate revision, so moving a bucket never invalidates Raft heartbeat IDs.
type shardAdmin struct {
	spb.UnimplementedShardAdminServer
	controller *sharding.Cluster
	groups     map[string]*remoteGroup
}

// Bundle files are partitioned by hash % N. The corresponding groups
// must form a contiguous prefix and use one generation across all regions.
func initialShards(cfg *cpconfig.Config) (uint32, error) {
	var generation string
	var n uint32
	for _, p := range cfg.Partitions {
		if path, ok := strings.CutPrefix(p.GroupID, warmup.GroupIDPrefix); ok {
			g, _, ok := strings.Cut(path, "/")
			if !ok || g == "" || generation != "" && generation != g {
				return 0, fmt.Errorf("inconsistent warmup generation for %q", p.GroupID)
			}
			generation, n = g, max(n, p.PartitionID+1)
		}
	}
	for _, p := range cfg.Partitions {
		if p.PartitionID < n && p.GroupID != warmup.GroupID(generation, p.Region, p.PartitionID) {
			return 0, fmt.Errorf("expected warmup group for %s/%d", p.Region, p.PartitionID)
		}
	}
	return max(1, n), nil
}

// RegisterShards binds the coordinator and its recovery workers to the CP lifetime.
func (s *Server) RegisterShards(ctx context.Context, server grpc.ServiceRegistrar) error {
	snap, err := s.store.Config(ctx)
	if err != nil {
		return err
	}
	cfg := snap.Config
	a := &shardAdmin{groups: make(map[string]*remoteGroup)}
	if cfg != nil && cfg.BucketCount > 0 {
		clients := map[string]sharding.Group{}
		for _, p := range cfg.Partitions {
			if p.GroupID == "" {
				continue
			}
			g := &remoteGroup{api: s, id: p.GroupID, region: p.Region, partition: p.PartitionID}
			a.groups[g.id], clients[g.id] = g, g
		}
		if len(clients) != len(cfg.Partitions) {
			return fmt.Errorf("each assignment requires a distinct group_id")
		}
		initial, err := initialShards(cfg)
		if err != nil {
			return err
		}
		catalog := sharding.Config{
			InitialShards: initial,
			Master:        cfg.MasterRegion(),
			Groups:        cfg.GroupsByShard(),
			Logger:        s.log,
		}
		catalog.Persistence, _ = s.store.(sharding.Persistence)
		a.controller, err = sharding.NewController(ctx, catalog, clients)
		if err != nil {
			return err
		}
	}
	s.shards = a
	spb.RegisterShardAdminServer(server, a)
	return nil
}

func (s *Server) Close() {
	if s.shards != nil && s.shards.controller != nil {
		s.shards.controller.Close()
		for _, g := range s.shards.groups {
			g.close()
		}
	}
}

var noCatalog = status.Error(codes.FailedPrecondition, "no Raft groups in Control Plane catalog")

func (a *shardAdmin) GetConfig(ctx context.Context, r *spb.GetConfigRequest) (*spb.Topology, error) {
	if a.controller == nil {
		return nil, noCatalog
	}
	return a.controller.GetConfig(ctx, r)
}

func (a *shardAdmin) GetOperation(ctx context.Context, r *spb.GetOperationRequest) (*spb.Operation, error) {
	if a.controller == nil {
		return nil, noCatalog
	}
	return a.controller.GetOperation(ctx, r)
}

func (a *shardAdmin) RemoveShard(ctx context.Context, r *spb.RemoveShardRequest) (*spb.Operation, error) {
	if a.controller == nil {
		return nil, noCatalog
	}
	return a.controller.RemoveShard(ctx, r)
}

func (a *shardAdmin) AddShard(ctx context.Context, r *spb.AddShardRequest) (*spb.Operation, error) {
	if a.controller == nil {
		return nil, noCatalog
	}
	return a.controller.AddShard(ctx, r)
}

type remoteGroup struct {
	api        *Server
	id, region string
	partition  uint32
	mu         sync.Mutex
	conn       *grpc.ClientConn
}

func (g *remoteGroup) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.conn != nil {
		g.conn.Close()
		g.conn = nil
	}
}

func (g *remoteGroup) client(ctx context.Context) (spb.BucketTransferClient, error) {
	snap, err := g.api.store.LiveConfig(ctx, g.api.clock.Now().UTC(), g.api.nodeTTL)
	if err != nil || snap.Config == nil {
		return nil, status.Error(codes.Unavailable, "no live configuration")
	}
	p, ok := snap.Config.Assignment(g.region, g.partition)
	n, exists := snap.Config.NodeByID(p.LeaderNodeID)
	if !ok || !exists || p.GroupID != g.id || !p.Ready || p.LeaderConflict || n.Address == "" {
		return nil, status.Errorf(codes.Unavailable, "group %s has no ready leader", g.id)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.conn == nil || g.conn.Target() != n.Address {
		conn, err := grpc.NewClient(n.Address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20)))
		if err != nil {
			return nil, err
		}
		if g.conn != nil {
			g.conn.Close()
		}
		g.conn = conn
	}
	return spb.NewBucketTransferClient(g.conn), nil
}

func (g *remoteGroup) Inspect(parent context.Context) (*spb.Group, error) {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	client, err := g.client(ctx)
	if err != nil {
		return nil, err
	}
	info, err := client.Inspect(ctx, &spb.GetConfigRequest{})
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "inspect %s: %v", g.id, err)
	}
	return info, nil
}

func (g *remoteGroup) ReadBucket(parent context.Context, q *spb.Query) (*spb.Result, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	client, err := g.client(ctx)
	if err != nil {
		return nil, err
	}
	return client.Export(ctx, q.GetExport())
}

func (g *remoteGroup) ApplyBucket(parent context.Context, c *spb.Command) (*spb.Result, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	client, err := g.client(ctx)
	if err != nil {
		return nil, err
	}
	return client.Apply(ctx, c.GetControl())
}
