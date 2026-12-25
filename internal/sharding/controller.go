package sharding

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	initialShard   = "0"
	gatewayTimeout = 5 * time.Second
	resumeReserve  = 250 * time.Millisecond
)

// Config describes prepared groups, keyed first by logical shard, then by
// region. The first InitialShards groups own buckets at bootstrap.
type Config struct {
	InitialShards  uint32
	Master         string
	Groups         map[string]map[string]string
	CutoverTimeout time.Duration
	Persistence    Persistence // nil for an in-memory Control Plane
	Logger         *slog.Logger
}

type Group interface {
	Inspect(context.Context) (*spb.Group, error)
	ReadBucket(context.Context, *spb.Query) (*spb.Result, error)
	ApplyBucket(context.Context, *spb.Command) (*spb.Result, error)
}

var _ spb.ShardAdminServer = (*Cluster)(nil)

// Cluster coordinates moves on the Control Plane. It owns no cache data.
type Cluster struct {
	spb.UnimplementedShardAdminServer
	ctx      context.Context
	stop     context.CancelCauseFunc
	wg       sync.WaitGroup
	cfg      Config
	regions  []string
	groups   map[string]Group
	topology atomic.Pointer[spb.Topology] // published snapshots are immutable

	// Serialize durable changes independently of short progress updates.
	// A sealed bucket can time out waiting for a turn and still run RESUME.
	changes        chan struct{}
	mu             sync.Mutex
	saving         bool
	operations     map[string]*spb.Operation
	active         *spb.Operation
	masterProgress chan struct{} // closed on each completed master move or a terminal failure
	nextID         uint64
	moves          []uint32
	transfers      map[string]*spb.Transfer
	writer         string
	revision       atomic.Int64 // etcd ModRevision of the last acknowledged snapshot
	saved          []byte
}

func (cfg Config) validate() error {
	initial := cfg.Groups[initialShard]
	if cfg.Master == "" || initial[cfg.Master] == "" {
		return fmt.Errorf("invalid initial shard or master region")
	}
	// Leave room for the Raft RESUME and the subsequent client retry.
	if cfg.CutoverTimeout < 0 || cfg.CutoverTimeout >= gatewayTimeout-resumeReserve {
		return fmt.Errorf("cutover timeout must be non-negative and below %s", gatewayTimeout-resumeReserve)
	}
	seen := map[string]bool{}
	for shard, locations := range cfg.Groups {
		if shard == "" || len(locations) != len(initial) {
			return fmt.Errorf("invalid topology for shard %q", shard)
		}
		for region := range initial {
			group := locations[region]
			if region == "" || group == "" || seen[group] {
				return fmt.Errorf("missing or duplicate group for %s/%s", region, shard)
			}
			seen[group] = true
		}
	}
	return nil
}

func NewController(parent context.Context, cfg Config, groups map[string]Group) (*Cluster, error) {
	cfg.InitialShards = max(1, cfg.InitialShards)
	if count%cfg.InitialShards != 0 {
		return nil, fmt.Errorf("initial shard count must divide %d buckets", count)
	}
	for i := range cfg.InitialShards {
		if cfg.Groups[strconv.Itoa(int(i))] == nil {
			return nil, fmt.Errorf("missing initial shard %d", i)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.CutoverTimeout == 0 {
		cfg.CutoverTimeout = 250 * time.Millisecond
	}
	cfg.Groups = maps.Clone(cfg.Groups)
	for id, groups := range cfg.Groups {
		cfg.Groups[id] = maps.Clone(groups)
	}
	ctx, stop := context.WithCancelCause(parent)
	c := &Cluster{ctx: ctx, stop: stop, cfg: cfg, regions: slices.Sorted(maps.Keys(cfg.Groups[initialShard])),
		groups:     maps.Clone(groups),
		changes:    make(chan struct{}, 1),
		operations: make(map[string]*spb.Operation)}
	top := &spb.Topology{Revision: 1, InitialShards: cfg.InitialShards, MasterRegion: cfg.Master, Current: make(map[string]*spb.RegionMap)}
	for _, regions := range cfg.Groups {
		for _, group := range regions {
			if c.groups[group] == nil {
				stop(context.Canceled)
				return nil, fmt.Errorf("missing Raft group %q", group)
			}
		}
	}
	for id := range count {
		top.Target = append(top.Target, strconv.Itoa(int(id%cfg.InitialShards)))
	}
	for region := range cfg.Groups[initialShard] {
		local := &spb.RegionMap{}
		for _, shard := range top.Target {
			local.Buckets = append(local.Buckets, &spb.Route{ShardId: shard, GroupId: cfg.Groups[shard][region], Epoch: 1})
		}
		top.Current[region] = local
	}
	c.transfers = make(map[string]*spb.Transfer)
	if cfg.Persistence != nil {
		if err := c.restore(top); err != nil {
			stop(err)
			return nil, err
		}
	} else {
		c.topology.Store(top)
	}
	return c, nil
}

func (c *Cluster) Close() {
	c.stop(context.Canceled)
	// A plan may still be starting workers under mu.
	c.mu.Lock()
	c.mu.Unlock()
	c.wg.Wait()
}

// lockChange reserves a snapshot revision before taking the state lock.
// save drops only mu for I/O, so another region cannot commit a stale map.
func (c *Cluster) lockChange(ctx context.Context) error {
	select {
	case c.changes <- struct{}{}:
		c.mu.Lock()
		if c.ctx.Err() == nil && ctx.Err() == nil {
			return nil
		}
		c.unlockChange()
	case <-ctx.Done():
	case <-c.ctx.Done():
	}
	if c.ctx.Err() != nil {
		return status.Error(codes.Unavailable, "cluster stopped")
	}
	return status.FromContextError(ctx.Err()).Err()
}

func (c *Cluster) unlockChange() {
	c.mu.Unlock()
	<-c.changes
}

func shardSizes(current []string) map[string]int {
	sizes := make(map[string]int)
	for _, id := range current {
		sizes[id]++
	}
	return sizes
}

// The new shard receives floor(B/N) buckets. Give the extra slots to the
// largest old shards first so existing owners never have to exchange buckets.
func plan(current []string, added string) ([]string, error) {
	sizes := shardSizes(current)
	n := len(sizes) + 1
	if sizes[added] > 0 {
		return nil, status.Error(codes.AlreadyExists, "shard already allocated")
	}
	if n > len(current) {
		return nil, status.Error(codes.ResourceExhausted, "no free bucket")
	}
	ids := slices.SortedFunc(maps.Keys(sizes), func(a, b string) int {
		return cmp.Or(cmp.Compare(sizes[b], sizes[a]), cmp.Compare(a, b))
	})
	for i, id := range ids {
		sizes[id] -= len(current) / n
		if i < len(current)%n {
			sizes[id]--
		}
	}
	target := slices.Clone(current)
	for i, id := range current {
		if sizes[id] > 0 {
			target[i] = added
			sizes[id]--
		}
	}
	return target, nil
}

// Fill the least loaded remaining shard, breaking ties by ID. With the
// balanced input produced by plan, only buckets of the departing shard move.
func planRemoval(current []string, removed string) ([]string, error) {
	sizes := shardSizes(current)
	if sizes[removed] == 0 {
		return nil, status.Error(codes.NotFound, "shard is not active")
	}
	delete(sizes, removed)
	if len(sizes) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "cannot remove the last shard")
	}
	ids := slices.Sorted(maps.Keys(sizes))
	target := slices.Clone(current)
	for i, owner := range current {
		if owner != removed {
			continue
		}
		to := ids[0]
		for _, id := range ids[1:] {
			if sizes[id] < sizes[to] {
				to = id
			}
		}
		target[i] = to
		sizes[to]++
	}
	return target, nil
}

func (c *Cluster) AddShard(ctx context.Context, req *spb.AddShardRequest) (*spb.Operation, error) {
	// A prepared shard and a blocked addition already have immutable group
	// IDs. Retrying by shard ID must use exactly that original placement.
	if len(req.GetRaftGroupIdsByRegion()) == 0 {
		id := req.GetShardId()
		c.mu.Lock()
		req = &spb.AddShardRequest{ShardId: id, RaftGroupIdsByRegion: c.cfg.Groups[id]}
		c.mu.Unlock()
	}
	return c.AddWithGroups(ctx, req, nil, nil)
}

// AddWithGroups also accepts leaders discovered after startup. Candidate
// clients stay private until all checks and the admission transaction pass.
// Prepare runs once after Inspect. Only the resulting CAS may be retried.
func (c *Cluster) AddWithGroups(ctx context.Context, req *spb.AddShardRequest, clients map[string]Group, prepare func() (PublishShard, error)) (*spb.Operation, error) {
	top := c.topology.Load()
	id := req.GetShardId()
	if prepare == nil {
		if op, err := c.resume(ctx, id, "ADD", req.GetRaftGroupIdsByRegion()); op != nil || err != nil {
			return op, err
		}
	}
	if slices.Contains(top.Target, id) || top.LastOperationByShard[id] != "" {
		return nil, status.Error(codes.AlreadyExists, "shard ID already used")
	}
	catalog, err := c.catalogForPlan(top)
	if err != nil {
		return nil, err
	}
	if prepare != nil {
		if catalog.ids[id] != nil || len(req.GetRaftGroupIdsByRegion()) != len(c.regions) {
			return nil, status.Error(codes.InvalidArgument, "expected a new shard in every region")
		}
		catalog.ids, catalog.clients = maps.Clone(catalog.ids), maps.Clone(catalog.clients)
		catalog.ids[id] = maps.Clone(req.RaftGroupIdsByRegion)
		for _, region := range c.regions {
			group := catalog.ids[id][region]
			if group == "" || clients[group] == nil || catalog.clients[group] != nil {
				return nil, status.Error(codes.InvalidArgument, "missing or reused Raft group")
			}
			catalog.clients[group] = clients[group]
		}
		catalog.prepare = prepare
	}
	if id == "" || catalog.ids[id] == nil || !maps.Equal(catalog.ids[id], req.GetRaftGroupIdsByRegion()) {
		return nil, status.Error(codes.InvalidArgument, "expected matching groups for every region")
	}
	target, err := plan(top.Target, id)
	if err != nil {
		return nil, err
	}
	return c.validateAndStart(ctx, top, target, id, "ADD", catalog)
}

func (c *Cluster) RemoveShard(ctx context.Context, req *spb.RemoveShardRequest) (*spb.Operation, error) {
	id := req.GetShardId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "shard ID is required")
	}
	top := c.topology.Load()
	if op, err := c.resume(ctx, id, "REMOVE", nil); op != nil || err != nil {
		return op, err
	}
	catalog, err := c.catalogForPlan(top)
	if err != nil {
		return nil, err
	}
	target, err := planRemoval(top.Target, id)
	if err != nil {
		return nil, err
	}
	return c.validateAndStart(ctx, top, target, id, "REMOVE", catalog)
}

// A secondary waits for the master's evictions and cannot evict independently.
// Check every source and destination, including the departing shard, before
// changing the map. Unused groups in the catalog need not be online.
func (c *Cluster) checkGroups(ctx context.Context, current []string, id string, catalog planCatalog) error {
	if len(c.regions) > 2 {
		return status.Error(codes.FailedPrecondition, "storage replication supports at most one secondary region")
	}
	active := map[string]bool{id: true}
	for _, owner := range current {
		active[owner] = true
	}
	var baseline, master *spb.Group
	for _, shard := range slices.Sorted(maps.Keys(active)) {
		regions := catalog.ids[shard]
		for _, region := range c.regions {
			gid := regions[region]
			info, err := catalog.clients[gid].Inspect(ctx)
			if err != nil {
				return err
			}
			if info.GetGroupId() != gid || info.ShardId != shard || info.Region != region || info.MasterRegion != c.cfg.Master {
				return status.Errorf(codes.FailedPrecondition, "unexpected identity or master for %s", gid)
			}
			if info.Store.GetMaxBytes() <= 0 || info.Store.GetMaxVersions() <= 0 || info.Store.GetMaxValueBytes() <= 0 {
				return status.Errorf(codes.FailedPrecondition, "missing or invalid Store limits for %s", gid)
			}
			if baseline == nil {
				baseline = info
			} else if !proto.Equal(baseline.Store, info.Store) {
				return status.Errorf(codes.FailedPrecondition, "incompatible Store limits: %s (%v), %s (%v)", baseline.GroupId, baseline.Store, gid, info.Store)
			}
			if max(1, info.InitialShards) != c.cfg.InitialShards {
				return status.Errorf(codes.FailedPrecondition, "incompatible initial shard count for %s", gid)
			}
			if region == c.cfg.Master {
				if master != nil && (info.TtlMs != master.TtlMs || info.IdempotencyBytes != master.IdempotencyBytes) {
					return status.Errorf(codes.FailedPrecondition, "incompatible TTL or idempotency settings for %s", gid)
				}
				master = info
				if len(regions) == 1 && info.TargetRegion == "" || len(regions) == 2 && info.TargetRegion != region && regions[info.TargetRegion] != "" {
					continue
				}
			} else if info.SourceGroupId == regions[c.cfg.Master] {
				continue
			}
			return status.Errorf(codes.FailedPrecondition, "inconsistent regional replication for %s", gid)
		}
	}
	return nil
}

// Published maps are immutable, including while a caller is inspecting
// the previous generation without the controller lock.
type planCatalog struct {
	ids     map[string]map[string]string
	clients map[string]Group
	prepare func() (PublishShard, error)
}

func (c *Cluster) catalogForPlan(top *spb.Topology) (planCatalog, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return planCatalog{ids: c.cfg.Groups, clients: c.groups}, c.canStart(top)
}

func (c *Cluster) canStart(top *spb.Topology) error {
	if c.ctx.Err() != nil {
		return status.Error(codes.Unavailable, "cluster stopped")
	}
	if c.active != nil || c.topology.Load() != top {
		return status.Error(codes.FailedPrecondition, "another plan is active or the map has changed")
	}
	return nil
}

// Inspect may involve network I/O. Recheck the immutable map under the lock
// so another plan cannot change the set of groups between validation and publish.
func (c *Cluster) validateAndStart(ctx context.Context, top *spb.Topology, target []string, id, action string, catalog planCatalog) (*spb.Operation, error) {
	if err := c.checkGroups(ctx, top.Target, id, catalog); err != nil {
		return nil, err
	}
	if err := c.lockChange(ctx); err != nil {
		return nil, err
	}
	defer c.unlockChange()
	if err := c.canStart(top); err != nil {
		return nil, err
	}
	var publish PublishShard
	if catalog.prepare != nil {
		var err error
		publish, err = catalog.prepare()
		if err != nil {
			return nil, err
		}
		if publish == nil {
			return nil, status.Error(codes.Internal, "missing catalog publisher")
		}
	}
	var moves []uint32
	for i, owner := range target {
		if owner != top.Target[i] {
			moves = append(moves, uint32(i))
		}
	}
	op := &spb.Operation{Id: fmt.Sprintf("op-%d", len(c.operations)+1), ShardId: id, Action: action, Status: "RUNNING", Regions: make(map[string]*spb.RegionProgress)}
	for _, region := range c.regions {
		op.Regions[region] = &spb.RegionProgress{Phase: "PLANNED", Total: uint32(len(moves))}
	}
	next := proto.Clone(top).(*spb.Topology)
	next.Target, next.Revision = target, top.Revision+1
	if next.LastOperationByShard == nil {
		next.LastOperationByShard = make(map[string]string)
	}
	next.LastOperationByShard[id] = op.Id
	c.operations[op.Id], c.active, c.moves = op, op, moves
	oldIDs, oldClients := c.cfg.Groups, c.groups
	if publish != nil {
		c.cfg.Groups, c.groups = catalog.ids, catalog.clients
	}
	if err := c.savePlan(ctx, next, publish); err != nil {
		if publish != nil {
			c.cfg.Groups, c.groups = oldIDs, oldClients
		}
		delete(c.operations, op.Id)
		c.active, c.moves = nil, nil
		return nil, err
	}
	c.topology.Store(next)
	if c.ctx.Err() == nil {
		c.startRegions()
	}
	return proto.Clone(op).(*spb.Operation), nil
}

// A repeat of the exact blocked request resumes its durable decision. Never
// replan partially moved buckets or start a second worker in a running region.
func (c *Cluster) resume(ctx context.Context, id, action string, groups map[string]string) (*spb.Operation, error) {
	c.mu.Lock()
	op := c.active
	if op == nil || op.Status != "BLOCKED" || op.ShardId != id || op.Action != action {
		c.mu.Unlock()
		return nil, nil
	}
	if action == "ADD" && !maps.Equal(c.cfg.Groups[id], groups) {
		c.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "blocked plan has different groups")
	}
	for _, p := range op.Regions {
		if p.Phase != "DONE" && p.Phase != "BLOCKED" {
			c.mu.Unlock()
			return nil, status.Error(codes.FailedPrecondition, "another region is still moving buckets")
		}
	}
	catalog := planCatalog{ids: c.cfg.Groups, clients: c.groups}
	top := c.topology.Load()
	c.mu.Unlock()
	checkErr := c.checkGroups(ctx, top.Target, id, catalog)
	if err := c.lockChange(ctx); err != nil {
		return nil, err
	}
	defer c.unlockChange()
	if c.active != op || c.topology.Load() != top {
		return nil, status.Error(codes.Aborted, "plan already resumed")
	}
	// A failed preflight forbids a new BEGIN, but a durable decision must
	// still be finished even if an unrelated group is offline. Keep BLOCKED
	// across restarts and run only the regions with pending transfers.
	if checkErr != nil && len(c.transfers) == 0 {
		return nil, checkErr
	}
	next := proto.Clone(op).(*spb.Operation)
	next.Status = "DONE"
	for region, p := range next.Regions {
		if p.Phase != "BLOCKED" {
			continue
		}
		if checkErr == nil {
			p.Phase, p.Reason, next.Status = "PLANNED", "", "RUNNING"
			continue
		}
		next.Status = "BLOCKED"
		p.Reason = status.Convert(checkErr).Message()
		if c.transfers[region] != nil {
			p.Phase = "PLANNED"
		}
	}
	c.operations[next.Id], c.active = next, next
	if err := c.save(ctx, top); err != nil {
		c.operations[op.Id], c.active = op, op
		return nil, err
	}
	if next.Status == "DONE" {
		c.active = nil
	} else if c.ctx.Err() == nil {
		c.startRegions()
	}
	return proto.Clone(next).(*spb.Operation), nil
}

func (c *Cluster) GetConfig(ctx context.Context, _ *spb.GetConfigRequest) (*spb.Topology, error) {
	if _, err := c.checkWriter(ctx); err != nil {
		return nil, err
	}
	return proto.Clone(c.topology.Load()).(*spb.Topology), nil
}

func (c *Cluster) GetOperation(ctx context.Context, req *spb.GetOperationRequest) (*spb.Operation, error) {
	raw, err := c.checkWriter(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.saving {
		c.mu.Unlock()
		// Admission or DONE may still be tentative. Use the same committed
		// snapshot we just read to check the writer.
		return savedOperation(raw, req.GetOperationId())
	}
	defer c.mu.Unlock()
	return operationByID(c.operations, req.GetOperationId())
}
