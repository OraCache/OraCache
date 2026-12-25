package node

import (
	"context"
	"strconv"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	rpb "github.com/OraCache/oracache/gen/replication/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/sharding"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (n *Node) identity() *spb.Group {
	cfg := n.cfg
	master := cfg.Region
	if cfg.Replication.SourceRegion != "" {
		master = cfg.Replication.SourceRegion
	}
	var target string
	if len(cfg.Replication.TargetRegions) == 1 {
		target = cfg.Replication.TargetRegions[0]
	}
	return &spb.Group{
		GroupId: cfg.GroupID, ShardId: strconv.FormatUint(uint64(cfg.ShardID), 10), Region: cfg.Region, MasterRegion: master,
		SourceGroupId: cfg.Replication.SourceGroupID, TargetRegion: target,
		TtlMs: cfg.TTL.Milliseconds(), IdempotencyBytes: cfg.Idempotency.MaxBytes, InitialShards: cfg.InitialShards,
		Store: sharding.StoreConfig(n.store.Config()),
	}
}

// The public cache wire format stays unchanged. Gateway supplies the expected
// owner in binary metadata. Raft checks that owner again at apply time.
type cacheServer struct {
	pb.CacheGatewayServer
	n *Node
}

func (s *cacheServer) getRoute(ctx context.Context) (*spb.Route, error) {
	if !s.n.cfg.BucketRouting {
		return nil, nil
	}
	values := metadata.ValueFromIncomingContext(ctx, "oracache-route-bin")
	if len(values) == 0 {
		return nil, nil
	}
	var r spb.Route
	if len(values) != 1 || proto.Unmarshal([]byte(values[0]), &r) != nil || r.GroupId == "" || r.Epoch == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid route")
	}
	return &r, nil
}

func (s *cacheServer) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	route, err := s.getRoute(ctx)
	if err != nil {
		return nil, err
	}
	if route == nil {
		return s.n.inst.GetBorrowed(ctx, r)
	}
	res, err := s.n.inst.ReadBucket(ctx, &spb.Query{Route: route, Request: &spb.Query_Get{Get: r}})
	return res.GetGet(), err
}
func (s *cacheServer) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	route, err := s.getRoute(ctx)
	if err != nil {
		return nil, err
	}
	if route == nil {
		return s.CacheGatewayServer.Put(ctx, r)
	}
	res, err := s.n.inst.ApplyBucket(ctx, &spb.Command{Route: route, Request: &spb.Command_Put{Put: r}})
	return res.GetPut(), err
}
func (s *cacheServer) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	route, err := s.getRoute(ctx)
	if err != nil {
		return nil, err
	}
	if route == nil {
		return s.CacheGatewayServer.Delete(ctx, r)
	}
	res, err := s.n.inst.ApplyBucket(ctx, &spb.Command{Route: route, Request: &spb.Command_Delete{Delete: r}})
	return res.GetDelete(), err
}

type transferServer struct {
	spb.UnimplementedBucketTransferServer
	n *Node
}

func (s *transferServer) Inspect(context.Context, *spb.GetConfigRequest) (*spb.Group, error) {
	st := s.n.Status()
	if !st.Ready || st.Role != "StateLeader" {
		return nil, status.Error(codes.Unavailable, "leader not ready")
	}
	if s.n.cfg.Idempotency.Enabled && !st.IdempotencyEnabled {
		return nil, status.Error(codes.Unavailable, "idempotency_v1 is not ready")
	}
	return s.n.identity(), nil
}
func (s *transferServer) Export(ctx context.Context, t *spb.Transfer) (*spb.Result, error) {
	return s.n.inst.ReadBucket(ctx, &spb.Query{Request: &spb.Query_Export{Export: t}})
}
func (s *transferServer) Apply(ctx context.Context, c *spb.Control) (*spb.Result, error) {
	return s.n.inst.ApplyBucket(ctx, &spb.Command{Request: &spb.Command_Control{Control: c}})
}

// One dispatcher owns the cursor. Advance the scan even on a failed delivery
// so a paused bucket cannot stall the other streams.
type bucketSource struct {
	*Node
	cursor uint32
}

func (s *bucketSource) Refresh() { s.agent.Refresh() }
func (s *bucketSource) Next(ctx context.Context, skip [partition.DefaultCount]byte) (*rpb.ReplicateRequest, []string, func(context.Context) error, error) {
	target := s.cfg.Replication.TargetRegions[0]
	pending, err := s.inst.ReadBucket(ctx, &spb.Query{Request: &spb.Query_Pending{Pending: &spb.Pending{Region: target, StartBucket: s.cursor, Excluded: skip[:]}}})
	if err != nil || pending.Pending == nil {
		return nil, nil, nil, err
	}
	events := pending.Pending.Events
	first, last := events[0], events[len(events)-1]
	id := partition.Of(first.Key, partition.DefaultCount)
	s.cursor = (id + 1) % partition.DefaultCount
	dest := s.cfg.ShardID
	var route *spb.Route
	if top := s.agent.Topology(); top != nil {
		region := top.Current[target]
		if len(region.GetBuckets()) != int(partition.DefaultCount) {
			return nil, nil, nil, status.Error(codes.Unavailable, "incomplete destination map")
		}
		route = region.Buckets[id]
		owner, err := strconv.ParseUint(route.GetShardId(), 10, 32)
		if err != nil {
			return nil, nil, nil, err
		}
		dest = uint32(owner)
	}
	req := &rpb.ReplicateRequest{SourceRegion: s.cfg.Region, TargetRegion: target, ShardId: s.cfg.ShardID, StreamId: s.cfg.GroupID, Batch: pending.Pending, Destination: route}
	ack := func(ctx context.Context) error {
		a := &spb.Ack{Bucket: id, Region: target, FirstSequence: first.Sequence, Sequence: last.Sequence}
		start := time.Now()
		_, err := s.inst.ApplyBucket(ctx, &spb.Command{Route: pending.Source, Request: &spb.Command_Ack{Ack: a}})
		s.observeBucket("ack", time.Since(start), err == nil)
		return err
	}
	return req, s.replicationTargets(target, dest), ack, nil
}

type bucketReceiver struct {
	rpb.UnimplementedReplicationServiceServer
	*Node
}

func (n *bucketReceiver) Replicate(ctx context.Context, r *rpb.ReplicateRequest) (*rpb.ReplicateResponse, error) {
	src := n.cfg.Replication
	events := r.Batch.GetEvents()
	if r.Entry != nil || r.Generation != 0 || r.SourceRegion != src.SourceRegion || r.TargetRegion != n.cfg.Region || r.StreamId == "" || len(events) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "invalid replication source or event")
	}
	// The sender may already own the bucket in a different logical shard.
	expected := src.SourceGroupID
	if r.ShardId != n.cfg.ShardID {
		if n.agent == nil || n.agent.Config() == nil {
			return nil, status.Error(codes.Unavailable, "missing source catalog")
		}
		assignment, ok := n.agent.Config().Assignment(r.SourceRegion, r.ShardId)
		if !ok || r.Destination == nil {
			return nil, status.Error(codes.FailedPrecondition, "unknown source shard")
		}
		expected = assignment.GroupID
	}
	if expected != r.StreamId {
		return nil, status.Error(codes.FailedPrecondition, "incorrect source group")
	}
	route := r.Destination
	if route == nil {
		route = &spb.Route{GroupId: n.cfg.GroupID, ShardId: n.identity().ShardId, Epoch: 1}
	}
	_, err := n.inst.ApplyBucket(ctx, &spb.Command{Route: route, Request: &spb.Command_Replicate{Replicate: r.Batch}})
	if err != nil {
		return nil, err
	}
	return &rpb.ReplicateResponse{AppliedId: events[len(events)-1].Sequence}, nil
}
