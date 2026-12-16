package cpapi

import (
	"context"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/sharding"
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
	catalog    sharding.Config
	groups     map[string]*remoteGroup
}

func (s *Server) RegisterShards(server grpc.ServiceRegistrar) error {
	snap, err := s.store.Config(context.Background())
	if err != nil {
		return err
	}
	cfg := snap.Config
	a := &shardAdmin{groups: make(map[string]*remoteGroup)}
	if cfg != nil && cfg.BucketCount > 0 {
		a.catalog = sharding.Config{Master: cfg.MasterRegion(), Initial: "0", Groups: make(map[string]map[string]string)}
		clients := map[string]sharding.Group{}
		for _, p := range cfg.Partitions {
			if p.GroupID == "" {
				continue
			}
			id := strconv.FormatUint(uint64(p.PartitionID), 10)
			if a.catalog.Groups[id] == nil {
				a.catalog.Groups[id] = map[string]string{}
			}
			a.catalog.Groups[id][p.Region] = p.GroupID
			g := &remoteGroup{api: s, id: p.GroupID, region: p.Region, partition: p.PartitionID}
			a.groups[g.id], clients[g.id] = g, g
		}
		// Synthetic agents without Raft group identities only supply liveness.
		if len(clients) > 0 {
			if len(clients) != len(cfg.Partitions) {
				return fmt.Errorf("each assignment requires a distinct group_id")
			}
			a.controller, err = sharding.NewController(context.Background(), a.catalog, clients)
			if err != nil {
				return err
			}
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

func (a *shardAdmin) AddShard(ctx context.Context, r *spb.AddShardRequest) (*spb.Operation, error) {
	if a.controller == nil {
		return nil, noCatalog
	}
	top, _ := a.GetConfig(ctx, nil)
	active := map[string]bool{}
	for _, id := range top.Target {
		active[id] = true
	}
	if active[r.GetShardId()] {
		return nil, status.Error(codes.AlreadyExists, "shard already allocated")
	}
	if r.GetShardId() == "" || len(r.RaftGroupIdsByRegion) == 0 || !maps.Equal(a.catalog.Groups[r.ShardId], r.RaftGroupIdsByRegion) {
		return nil, status.Error(codes.InvalidArgument, "expected prepared groups for every region")
	}
	// Verify storage identities and replication wiring before publishing a plan.
	if len(a.catalog.Groups[r.ShardId]) > 2 {
		return nil, status.Error(codes.FailedPrecondition, "storage replication supports at most one secondary region")
	}
	active[r.ShardId] = true
	for id := range active {
		regions := a.catalog.Groups[id]
		for region, gid := range regions {
			g := a.groups[gid]
			check, cancel := context.WithTimeout(ctx, 3*time.Second)
			client, err := g.client(check)
			if err != nil {
				cancel()
				return nil, err
			}
			info, err := client.Inspect(check, &spb.GetConfigRequest{})
			cancel()
			if err != nil {
				return nil, status.Errorf(codes.Unavailable, "inspect %s: %v", gid, err)
			}
			if info.ShardId != id || info.Region != region || info.GroupId != gid || info.MasterRegion != top.MasterRegion {
				return nil, status.Errorf(codes.FailedPrecondition, "unexpected identity or master for %s", gid)
			}
			if region == top.MasterRegion {
				if len(regions) == 1 && info.TargetRegion == "" || len(regions) == 2 && info.TargetRegion != region && regions[info.TargetRegion] != "" {
					continue
				}
			} else if info.SourceGroupId == regions[top.MasterRegion] {
				continue
			}
			return nil, status.Errorf(codes.FailedPrecondition, "inconsistent regional replication for %s", gid)
		}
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
