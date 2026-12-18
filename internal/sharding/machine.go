// Package sharding coordinates online bucket transfers across regional Raft groups.
package sharding

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	count       = partition.DefaultCount
	outboxBytes = 512 << 10
)

var (
	stale     = status.Error(codes.FailedPrecondition, "STALE_ROUTE")
	switching = status.Error(codes.FailedPrecondition, "BUCKET_SWITCHING")
	invalid   = status.Error(codes.InvalidArgument, "invalid bucket request")
)

func bucketID(key string) uint32 { return partition.Of(key, count) }

type bucket struct {
	data         *store.Store
	stream       *spb.Stream
	pendingBytes int // encoded Stream.pending fields, rebuilt on restore
}

// A slot retains the last transfer fence even after its data is cleaned up.
type slot struct {
	live        *bucket
	epoch, last uint64
	step        spb.Control_Step
}

// All access, including reads, is serialized by the Raft owner loop.
// Each group participates in at most one transfer at a time.
type machine struct {
	data                         *store.Store
	pendingCount                 *atomic.Int64
	limit                        int
	group, shard, region, master string
	sourceGroupID                string
	regions                      []string
	revision                     uint64
	slots                        [count]slot
	transfer                     *spb.Transfer
	export                       *spb.Journal
	changeBytes                  int // encoded Journal.changes fields
	staging                      *bucket
	applied                      uint64
	ready                        bool
}

// StoreConfig reports effective limits, including defaults resolved by Store.
func StoreConfig(c store.Config) *spb.StoreConfig {
	return &spb.StoreConfig{MaxBytes: c.MaxBytes, MaxVersions: int64(c.MaxVersions), MaxValueBytes: int64(c.MaxValueBytes)}
}

// Peers must apply the same limits and accept the same replication source
// after an election, including while a bucket transfer waits for evictions.
func (m *machine) RaftConfig() string {
	c := m.data.Config()
	return fmt.Sprintf("sharding/v1 %q %q %q %q %q %d %d %d %d",
		m.shard, m.region, m.master, m.regions, m.sourceGroupID, c.MaxBytes, c.MaxVersions, c.MaxValueBytes, m.limit)
}

// NewMachine binds the bucket protocol to the storage node's existing Store.
// All live buckets share the node's memory budget, LRU and revision sequence.
func NewMachine(data *store.Store, identity *spb.Group, limit int, pending *atomic.Int64) *machine {
	if pending == nil {
		pending = new(atomic.Int64)
	}
	m := &machine{
		data: data, group: identity.GroupId, shard: identity.ShardId, region: identity.Region,
		master: identity.MasterRegion, sourceGroupID: identity.SourceGroupId, limit: limit, pendingCount: pending,
	}
	m.regions = []string{m.master}
	if identity.TargetRegion != "" {
		m.regions = append(m.regions, identity.TargetRegion)
	} else if m.master != m.region {
		m.regions = append(m.regions, m.region)
	}
	if m.shard == initialShard {
		for id := range count {
			m.slots[id] = slot{live: m.emptyBucket(), epoch: 1}
		}
	}
	return m
}

func (m *machine) emptyBucket() *bucket {
	return &bucket{data: m.data, stream: &spb.Stream{}}
}

func (m *machine) pendingDelta(n int) {
	if m.pendingCount != nil {
		m.pendingCount.Add(int64(n))
	}
}

func (m *machine) local(key string) *spb.Route {
	return &spb.Route{GroupId: m.group, ShardId: m.shard, Epoch: m.slots[bucketID(key)].epoch}
}

func (m *machine) streamID(id uint32) string { return fmt.Sprintf("%s/%d", m.master, id) }

func (m *machine) owns(r *spb.Route) bool {
	return r.GetGroupId() == m.group && r.GetShardId() == m.shard
}

func (m *machine) lookup(id uint32, r *spb.Route) (*bucket, error) {
	if id >= count || !m.owns(r) {
		return nil, stale
	}
	s := &m.slots[id]
	// Ownership depends only on group, shard and epoch. Unknown protobuf
	// fields must never let a request bypass the sealed source.
	if t := m.transfer; t != nil && t.Bucket == id {
		if (m.export.GetSealed() && r.Epoch == s.epoch) || (m.staging != nil && r.Epoch == t.To.Epoch) {
			return nil, switching
		}
	}
	if s.live == nil || r.Epoch != s.epoch {
		return nil, stale
	}
	return s.live, nil
}

// Direct node RPCs and batch entries are fenced by the same live slots.
func (m *machine) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	out, err := m.ReadBucket(&spb.Query{Route: m.local(r.GetKey()), Request: &spb.Query_Get{Get: r}})
	return out.GetGet(), err
}
func (m *machine) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	out, err := m.ApplyBucket(&spb.Command{Route: m.local(r.GetKey()), Request: &spb.Command_Put{Put: r}})
	return out.GetPut(), err
}
func (m *machine) Delete(_ context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	out, err := m.ApplyBucket(&spb.Command{Route: m.local(r.GetKey()), Request: &spb.Command_Delete{Delete: r}})
	return out.GetDelete(), err
}

func (m *machine) CheckBatch(req *pb.BatchPutRequest) error {
	for _, r := range req.Items {
		if _, err := m.lookup(bucketID(r.Key), m.local(r.Key)); err != nil {
			return err
		}
	}
	return nil
}

func (m *machine) ReadBucket(q *spb.Query) (*spb.Result, error) {
	switch r := q.Request.(type) {
	case *spb.Query_Get:
		if r.Get.GetKey() == "" {
			return nil, invalid
		}
		b, err := m.lookup(bucketID(r.Get.Key), q.Route)
		if err != nil {
			return nil, err
		}
		v := b.data.Peek(r.Get.Key, r.Get.Rev)
		res := &pb.GetResponse{Rev: v.Version.Rev, Data: v.Version.Data, LatestRev: v.LatestRev, Status: pb.GetStatus_GET_STATUS_MISS}
		switch v.Status {
		case store.GetHit:
			res.Status = pb.GetStatus_GET_STATUS_HIT
		case store.GetVersionNotFound:
			res.Status = pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND
		}
		return &spb.Result{Get: res}, nil
	case *spb.Query_Pending:
		return m.pending(r.Pending)
	case *spb.Query_Export:
		return m.tail(r.Export)
	default:
		return nil, invalid
	}
}

func (m *machine) ApplyBucket(c *spb.Command) (*spb.Result, error) {
	if control := c.GetControl(); control != nil {
		return m.control(control)
	}
	if a := c.GetAck(); a != nil {
		b, err := m.lookup(a.Bucket, c.Route)
		if err != nil {
			return nil, err
		}
		before := len(b.stream.Pending)
		if err = m.ack(b, a); err != nil {
			return nil, err
		}
		m.pendingDelta(len(b.stream.Pending) - before)
		m.record(a.Bucket, &spb.Change{Effect: &spb.Change_Ack{Ack: a}})
		return &spb.Result{}, nil
	}
	var key string
	switch req := c.Request.(type) {
	case *spb.Command_Put:
		key = req.Put.GetKey()
	case *spb.Command_Delete:
		key = req.Delete.GetKey()
	case *spb.Command_Replicate:
		if events := req.Replicate.GetEvents(); len(events) > 0 {
			key = events[0].GetKey()
		}
	}
	if key == "" {
		return nil, invalid
	}
	id := bucketID(key)
	b, err := m.lookup(id, c.Route)
	if err != nil {
		return nil, err
	}
	if batch := c.GetReplicate(); batch != nil {
		if m.region == m.master || proto.Size(batch) > outboxBytes {
			return nil, invalid
		}
		applied, err := m.replay(b, id, batch)
		if err != nil {
			return nil, err
		}
		if len(applied) > 0 {
			m.revision = max(m.revision, b.data.Revision())
			m.recordEvents(id, applied...)
		}
		return &spb.Result{}, nil
	}
	if m.region != m.master {
		return nil, status.Error(codes.FailedPrecondition, "client mutations require master region")
	}

	e := &spb.Event{Key: key}
	events := []*spb.Event{e}
	out := &spb.Result{}
	if put := c.GetPut(); put != nil {
		out.Put = &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_TOO_LARGE}
		if int64(len(key)+len(put.Data)+96) > b.data.Config().MaxBytes {
			return out, nil
		}
		e.Data, e.Rev = put.Data, m.revision+1
		res, err := b.data.PutPlanned(key, put.Data, put.ExpectedRev, m.revision, func(keys []string, retained int, onImport []string) error {
			e.Retained = uint32(retained)
			// Evictions precede the Put, including when both belong to the same bucket.
			if len(keys) > 1 {
				events = append(appendEvictions(nil, keys[:len(keys)-1]), e)
			}
			return m.admit(appendEvictions(events, onImport))
		})
		if errors.Is(err, store.ErrRevisionsExhausted) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		if err != nil {
			return nil, err
		}
		out.Put.Rev = res.Rev
		switch res.Status {
		case store.PutConflict:
			out.Put.Status = pb.PutStatus_PUT_STATUS_CONFLICT
			return out, nil
		case store.PutTooLarge:
			return out, nil
		}
		m.revision = res.Rev
		out.Put.Status = pb.PutStatus_PUT_STATUS_OK
	} else {
		e.Delete, e.Rev = true, c.GetDelete().Rev
		out.Delete = &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_NOT_FOUND}
		deleted, err := b.data.DeletePlanned(key, e.Rev, func(onImport []string) error {
			return m.admit(appendEvictions(events, onImport))
		})
		if err != nil {
			return nil, err
		}
		if !deleted {
			return out, nil
		}
		out.Delete.Status = pb.DeleteStatus_DELETE_STATUS_DELETED
	}
	// onImport is admission-only until ACTIVATE. DISCARD needs no rollback.
	m.publish(events)
	return out, nil
}

func appendEvictions(events []*spb.Event, keys []string) []*spb.Event {
	for _, key := range keys {
		events = append(events, &spb.Event{Key: key, Delete: true})
	}
	return events
}

func (m *machine) publish(events []*spb.Event) {
	for _, change := range events {
		bucket := bucketID(change.Key)
		m.advance(m.slots[bucket].live, change)
		if m.region == m.master && len(m.regions) > 1 {
			m.pendingDelta(1)
		}
		m.recordEvents(bucket, change)
	}
}

func (m *machine) advance(b *bucket, e *spb.Event) {
	b.stream.Sequence = e.Sequence
	if m.region == m.master && len(m.regions) > 1 {
		b.stream.Pending = append(b.stream.Pending, e)
		b.pendingBytes += pendingSize(e)
	}
}

// A lost ACK can cause a retry of the same prefix plus newer events. Validate
// the whole range and return only the suffix to record in a running transfer.
func (m *machine) replay(b *bucket, id uint32, batch *spb.EventBatch) ([]*spb.Event, error) {
	events := batch.GetEvents()
	if len(events) == 0 || events[0].GetSequence() == 0 {
		return nil, invalid
	}
	first := events[0].Sequence
	if first-1 > b.stream.Sequence {
		return nil, status.Error(codes.FailedPrecondition, "unexpected stream sequence gap")
	}
	stream := m.streamID(id)
	for i, e := range events {
		if e.GetKey() == "" || bucketID(e.Key) != id || e.StreamId != stream ||
			e.Sequence == 0 || e.Sequence != first+uint64(i) {
			return nil, status.Error(codes.FailedPrecondition, "unexpected stream or sequence gap")
		}
	}
	if events[len(events)-1].Sequence <= b.stream.Sequence {
		return nil, nil
	}
	events = events[b.stream.Sequence-(first-1):]
	changes := make([]store.ReplicaChange, len(events))
	for i, e := range events {
		changes[i] = store.ReplicaChange{
			Key: e.Key, Version: store.Version{Rev: e.Rev, Data: e.Data}, Retained: e.Retained, Delete: e.Delete,
		}
	}
	if err := b.data.ApplyReplicaBatch(changes); err != nil {
		if errors.Is(err, store.ErrNoSpace) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	for _, e := range events {
		m.advance(b, e)
	}
	return events, nil
}
