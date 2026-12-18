package sharding

import (
	"context"
	"fmt"
	"io"
	"log"
	"strconv"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/shardraft"
	"go.etcd.io/raft/v3"
	"google.golang.org/protobuf/proto"
)

// Local tests issue a single request to the current owner. Gateway retry
// and cache invalidation are exercised against the real Forwarder.
type localClient struct {
	cluster *Cluster
	region  string
}

func (c *Cluster) client(region string) localClient { return localClient{c, region} }

func (c localClient) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	route := c.cluster.topology.Load().Current[c.region].Buckets[bucketID(r.Key)]
	out, err := c.cluster.groups[route.GroupId].ReadBucket(ctx, &spb.Query{Route: route, Request: &spb.Query_Get{Get: r}})
	if err == nil {
		out.Get.ServedBy = &pb.ServedBy{Region: c.region, Instance: route.GroupId}
	}
	return out.GetGet(), err
}

func (c localClient) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	region := c.cluster.cfg.Master
	route := c.cluster.topology.Load().Current[region].Buckets[bucketID(r.Key)]
	out, err := c.cluster.groups[route.GroupId].ApplyBucket(ctx, &spb.Command{Route: route, Request: &spb.Command_Put{Put: r}})
	if err == nil {
		out.Put.ServedBy = &pb.ServedBy{Region: region, Instance: route.GroupId}
	}
	return out.GetPut(), err
}

func (c localClient) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	route := c.cluster.topology.Load().Current[c.cluster.cfg.Master].Buckets[bucketID(r.Key)]
	out, err := c.cluster.groups[route.GroupId].ApplyBucket(ctx, &spb.Command{Route: route, Request: &spb.Command_Delete{Delete: r}})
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

type localGroup struct {
	*shardraft.Instance
	info *spb.Group
}

func (g *localGroup) Inspect(context.Context) (*spb.Group, error) {
	return proto.Clone(g.info).(*spb.Group), nil
}

func startLocal(parent context.Context, cfg Config) (*Cluster, error) {
	return startWithLimits(parent, cfg, store.Config{}, 0)
}

func startWithLimits(parent context.Context, cfg Config, storage store.Config, outboxLimit int) (*Cluster, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	groups := make(map[string]Group)
	instances := make(map[string]*shardraft.Instance)
	var secondary string
	for region := range cfg.Groups[initialShard] {
		if region != cfg.Master {
			secondary = region
		}
	}

	net := shardraft.NewMemoryNetwork()
	logger := &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)}
	for shard, locations := range cfg.Groups {
		id, err := strconv.ParseUint(shard, 10, 32)
		if err != nil {
			return nil, err
		}
		for region, group := range locations {
			data, err := store.New(storage)
			if err != nil {
				return nil, err
			}
			info := &spb.Group{GroupId: group, ShardId: shard, Region: region, MasterRegion: cfg.Master, Store: StoreConfig(data.Config())}
			if region != cfg.Master {
				info.SourceGroupId = locations[cfg.Master]
			} else {
				info.TargetRegion = secondary
			}
			m := NewMachine(data, info, outboxLimit, nil)
			n, err := shardraft.NewInstance(shardraft.Config{
				GroupID: group, RegionID: region, ShardID: uint32(id), PeerID: 1,
				Peers: []shardraft.Peer{{ID: 1}}, TickInterval: 5 * time.Millisecond, Logger: logger,
			}, m, net)
			if err != nil {
				return nil, err
			}
			if err = net.Register(n); err != nil {
				return nil, err
			}
			groups[group] = &localGroup{Instance: n, info: info}
			instances[group] = n
		}
	}
	c, err := NewController(parent, cfg, groups)
	if err != nil {
		return nil, err
	}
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
	if secondary != "" {
		for _, locations := range cfg.Groups {
			source := c.groups[locations[cfg.Master]]
			c.wg.Go(func() { c.replicate(source, secondary) })
		}
	}
	return c, nil
}
