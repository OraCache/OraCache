package cpapi

import (
	"context"
	"fmt"
	"sync"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/sharding"
	"github.com/OraCache/oracache/internal/statestore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Catalog growth changes the config revision once. Subsequent bucket moves
// have a separate revision and never invalidate Raft heartbeat IDs.
type shardAdmin struct {
	spb.UnimplementedShardAdminServer
	api        *Server
	controller *sharding.Cluster
	mu         sync.Mutex
	next       uint32
	publishing chan struct{} // only heartbeats for next wait for the admission CAS
	pending    map[string]statestore.Heartbeat
	groups     map[string]*remoteGroup
}

// RegisterShards binds the coordinator and its recovery workers to the CP lifetime.
func (s *Server) RegisterShards(ctx context.Context, server grpc.ServiceRegistrar) error {
	snap, err := s.store.Config(ctx)
	if err != nil {
		return err
	}
	cfg := snap.Config
	a := &shardAdmin{api: s, groups: make(map[string]*remoteGroup)}
	if cfg != nil && cfg.BucketCount > 0 {
		a.next = cfg.PartitionCount
		a.pending = make(map[string]statestore.Heartbeat)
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
		initial, err := cfg.BootstrapShards()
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
		s.shards.mu.Lock()
		defer s.shards.mu.Unlock()
		for _, g := range s.shards.groups {
			g.close()
		}
		s.shards.groups = nil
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
	return a.addShard(ctx, r)
}

type remoteGroup struct {
	api        *Server
	id, region string
	partition  uint32
	// Used only for the private pre-admission Inspect. All transfers
	// resolve the current leader from the published catalog.
	candidate string
	mu        sync.Mutex
	conn      *grpc.ClientConn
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
	return g.connect(n.Address)
}

func (g *remoteGroup) connect(address string) (spb.BucketTransferClient, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.conn == nil || g.conn.Target() != address {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20)))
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
	var client spb.BucketTransferClient
	var err error
	if g.candidate != "" {
		client, err = g.connect(g.candidate)
		g.candidate = ""
	} else {
		client, err = g.client(ctx)
	}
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
