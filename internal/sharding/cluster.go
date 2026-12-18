package sharding

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
)

const (
	initialShard   = "0"
	gatewayTimeout = 5 * time.Second
	resumeReserve  = 250 * time.Millisecond
)

// Config describes prepared groups, keyed first by logical shard, then by
// region. Shard 0 owns all buckets at bootstrap, as in NewMachine.
type Config struct {
	Master         string
	Groups         map[string]map[string]string
	CutoverTimeout time.Duration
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

	mu             sync.Mutex
	operations     map[string]*spb.Operation
	active         *spb.Operation
	masterProgress chan struct{} // closed on each completed master move or a terminal failure
	nextID         uint64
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
		operations: make(map[string]*spb.Operation)}
	top := &spb.Topology{Revision: 1, MasterRegion: cfg.Master, Current: make(map[string]*spb.RegionMap)}
	for _, regions := range cfg.Groups {
		for _, group := range regions {
			if c.groups[group] == nil {
				stop(context.Canceled)
				return nil, fmt.Errorf("missing Raft group %q", group)
			}
		}
	}
	for region, group := range cfg.Groups[initialShard] {
		local := &spb.RegionMap{}
		for range count {
			local.Buckets = append(local.Buckets, &spb.Route{ShardId: initialShard, GroupId: group, Epoch: 1})
		}
		top.Current[region] = local
	}
	for range count {
		top.Target = append(top.Target, initialShard)
	}
	c.topology.Store(top)
	return c, nil
}

func (c *Cluster) Close() {
	c.mu.Lock()
	c.stop(context.Canceled)
	c.mu.Unlock()
	c.wg.Wait()
}

func wait(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
