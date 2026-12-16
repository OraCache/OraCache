package sharding

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/shardraft"
	"go.etcd.io/raft/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ pb.CacheGatewayServer = (*Gateway)(nil)

type Gateway struct {
	pb.UnimplementedCacheGatewayServer
	region  string
	cluster *Cluster
	routes  atomic.Pointer[spb.Topology]
	waiting atomic.Int32
}

func (g *Gateway) refresh() {
	for {
		old, next := g.routes.Load(), g.cluster.topology.Load()
		if old.GetRevision() >= next.Revision || g.routes.CompareAndSwap(old, next) {
			return
		}
	}
}

// In-process notification keeps paused writes out of the Raft log. A late
// waiter either sees a closed channel or a different transfer and reroutes.
func (g *Gateway) awaitOwner(ctx context.Context, region string, id uint32, transferID uint64) error {
	c := g.cluster
	c.mu.Lock()
	a := c.attempts[region]
	c.mu.Unlock()
	if a == nil || a.transfer.Bucket != id || a.transfer.Id != transferID {
		return nil
	}
	if g.waiting.Add(1) > 256 {
		g.waiting.Add(-1)
		return status.Error(codes.ResourceExhausted, "gateway switch queue full")
	}
	defer g.waiting.Add(-1)
	select {
	case <-a.serving:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-c.ctx.Done():
		return status.Error(codes.Unavailable, "cluster stopped")
	}
}

type dispatch func(context.Context, Group, *spb.Route) (*spb.Result, error)

// Only the two ownership errors prove that a write did not take effect.
func (g *Gateway) call(parent context.Context, key, region string, send dispatch) (*spb.Result, error) {
	if key == "" {
		return nil, invalid
	}
	ctx, cancel := context.WithTimeout(parent, gatewayTimeout)
	defer cancel()
	id := bucketID(key)
	for {
		route := g.routes.Load().Current[region].Buckets[id]
		out, err := send(ctx, g.cluster.groups[route.GroupId], route)
		if err == nil {
			who := &pb.ServedBy{Region: region, Instance: route.GroupId}
			switch {
			case out.Get != nil:
				out.Get.ServedBy = who
			case out.Put != nil:
				out.Put.ServedBy = who
			case out.Delete != nil:
				out.Delete.ServedBy = who
			}
			return out, nil
		}
		if errors.Is(err, stale) {
			g.refresh()
			if route == g.routes.Load().Current[region].Buckets[id] {
				return nil, err
			}
			continue
		}
		var blocked *switchingError
		if !errors.As(err, &blocked) {
			return nil, err
		}
		if err := g.awaitOwner(ctx, region, id, blocked.transferID); err != nil {
			return nil, err
		}
		g.refresh()
	}
}

func (g *Gateway) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	out, err := g.call(ctx, r.GetKey(), g.region, func(ctx context.Context, n Group, route *spb.Route) (*spb.Result, error) {
		return n.ReadBucket(ctx, &spb.Query{Route: route, Request: &spb.Query_Get{Get: r}})
	})
	return out.GetGet(), err
}

func (g *Gateway) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	out, err := g.call(ctx, r.GetKey(), g.cluster.cfg.Master, func(ctx context.Context, n Group, route *spb.Route) (*spb.Result, error) {
		return n.ApplyBucket(ctx, &spb.Command{Route: route, Request: &spb.Command_Put{Put: r}})
	})
	return out.GetPut(), err
}

func (g *Gateway) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	out, err := g.call(ctx, r.GetKey(), g.cluster.cfg.Master, func(ctx context.Context, n Group, route *spb.Route) (*spb.Result, error) {
		return n.ApplyBucket(ctx, &spb.Command{Route: route, Request: &spb.Command_Delete{Delete: r}})
	})
	return out.GetDelete(), err
}

// Each worker owns a (source group, destination region) pair. After a move the
// new source takes over pending events. An old ACK cannot mutate a new owner.
func (c *Cluster) replicate(source Group, region string) {
	q := &spb.Pending{Region: region}
	for c.ctx.Err() == nil {
		out, err := source.ReadBucket(c.ctx, &spb.Query{Request: &spb.Query_Pending{Pending: q}})
		if err != nil || out.Pending == nil {
			wait(c.ctx, 5*time.Millisecond)
			continue
		}
		events := out.Pending.Events
		id := bucketID(events[0].Key)
		q.StartBucket = (id + 1) % count
		to := c.topology.Load().Current[region].Buckets[id]
		_, err = c.groups[to.GroupId].ApplyBucket(c.ctx, &spb.Command{Route: to, Request: &spb.Command_Replicate{Replicate: out.Pending}})
		if err == nil {
			ack := &spb.Ack{Region: region, Bucket: id, FirstSequence: events[0].Sequence, Sequence: events[len(events)-1].Sequence}
			_, err = source.ApplyBucket(c.ctx, &spb.Command{Route: out.Source, Request: &spb.Command_Ack{Ack: ack}})
		}
		if err != nil {
			wait(c.ctx, 2*time.Millisecond)
		}
	}
}

type localCluster struct {
	*Cluster
	gateways map[string]*Gateway
}

func (c *localCluster) Gateway(region string) *Gateway { return c.gateways[region] }

func Start(parent context.Context, cfg Config) (*localCluster, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(parent)
	groups := make(map[string]Group)
	instances := make(map[string]*shardraft.Instance)
	regions := slices.Sorted(maps.Keys(cfg.Groups[cfg.Initial]))

	net := shardraft.NewMemoryNetwork()
	logger := &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)}
	for i, shard := range slices.Sorted(maps.Keys(cfg.Groups)) {
		for _, region := range regions {
			group := cfg.Groups[shard][region]
			m := &machine{data: testStore(), group: group, shard: shard, region: region, master: cfg.Master, regions: regions}
			if shard == cfg.Initial {
				for id := range count {
					m.slots[id] = slot{live: m.emptyBucket(), epoch: 1}
				}
			}
			n, err := shardraft.NewInstance(shardraft.Config{
				GroupID: group, RegionID: region, ShardID: uint32(i + 1), PeerID: 1,
				Peers: []shardraft.Peer{{ID: 1}}, TickInterval: 5 * time.Millisecond, Logger: logger,
			}, m, net)
			if err != nil {
				stop()
				return nil, err
			}
			if err = net.Register(n); err != nil {
				stop()
				return nil, err
			}
			groups[group] = n
			instances[group] = n
		}
	}
	controller, err := NewController(ctx, cfg, groups)
	if err != nil {
		stop()
		return nil, err
	}
	c := &localCluster{Cluster: controller, gateways: make(map[string]*Gateway)}
	c.wg.Go(func() { <-c.ctx.Done(); stop() })
	for group, n := range instances {
		c.wg.Go(func() {
			if err := n.Run(c.ctx); err != nil {
				c.stop(fmt.Errorf("group %s: %w", group, err))
			}
		})
	}
	boot, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	for group, n := range instances {
		for !n.Status().Ready {
			if !wait(boot, 5*time.Millisecond) {
				c.Close()
				return nil, fmt.Errorf("starting %s: %w", group, context.Cause(boot))
			}
		}
	}
	for _, region := range regions {
		g := &Gateway{region: region, cluster: c.Cluster}
		g.refresh()
		c.gateways[region] = g
		c.wg.Go(func() {
			for wait(c.ctx, 100*time.Millisecond) {
				g.refresh()
			}
		})
		if region != cfg.Master {
			for _, groups := range cfg.Groups {
				source := c.groups[groups[cfg.Master]]
				c.wg.Go(func() { c.replicate(source, region) })
			}
		}
	}
	return c, nil
}
