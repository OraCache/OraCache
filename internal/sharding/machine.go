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

// The local caller can also identify the attempt that rejected the request.
type switchingError struct {
	transferID uint64
}

func (*switchingError) GRPCStatus() *status.Status { return status.Convert(switching) }
func (*switchingError) Error() string              { return switching.Error() }
func (*switchingError) Unwrap() error              { return switching }

type bucket struct {
	data   *store.Store
	stream *spb.Stream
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
	regions                      []string
	revision                     uint64
	slots                        [count]slot
	transfer                     *spb.Transfer
	export                       *spb.Journal
	staging                      *bucket
	applied                      uint64
	ready                        bool
}

// NewMachine binds the bucket protocol to the storage node's existing Store.
// All live buckets share the node's memory budget, LRU and revision sequence.
func NewMachine(data *store.Store, identity *spb.Group, limit int, pending *atomic.Int64) *machine {
	m := &machine{data: data, group: identity.GroupId, shard: identity.ShardId, region: identity.Region, master: identity.MasterRegion, limit: limit, pendingCount: pending}
	m.regions = []string{m.master}
	if identity.TargetRegion != "" {
		m.regions = append(m.regions, identity.TargetRegion)
	} else if m.master != m.region {
		m.regions = append(m.regions, m.region)
	}
	if m.shard == "0" {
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
			return nil, &switchingError{transferID: t.Id}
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
		res, err := b.data.PutPlanned(key, put.Data, put.ExpectedRev, m.revision, func(keys []string, retained int) error {
			e.Retained = uint32(retained)
			// Evictions precede the Put, including when both belong to the same bucket.
			if len(keys) > 1 {
				events = make([]*spb.Event, len(keys))
				for i, victim := range keys[:len(keys)-1] {
					events[i] = &spb.Event{Key: victim, Delete: true}
				}
				events[len(keys)-1] = e
			}
			return m.admit(events)
		})
		if errors.Is(err, store.ErrRevisionsExhausted) || errors.Is(err, store.ErrNoSpace) {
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
		if b.data.Peek(key, e.Rev).Status != store.GetHit {
			return out, nil
		}
		if err := m.admit(events); err != nil {
			return nil, err
		}
		b.data.Delete(key, e.Rev)
		out.Delete.Status = pb.DeleteStatus_DELETE_STATUS_DELETED
	}
	for _, change := range events {
		bucket := bucketID(change.Key)
		m.advance(m.slots[bucket].live, change)
		if m.region == m.master && len(m.regions) > 1 {
			m.pendingDelta(1)
		}
		m.recordEvents(bucket, change)
	}
	return out, nil
}

func (m *machine) advance(b *bucket, e *spb.Event) {
	b.stream.Sequence = e.Sequence
	if m.region == m.master && len(m.regions) > 1 {
		b.stream.Pending = append(b.stream.Pending, e)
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
