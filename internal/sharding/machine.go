// Package sharding coordinates online bucket transfers across regional Raft groups.
package sharding

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"github.com/OraCache/oracache/internal/ttl"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	count                    = partition.DefaultCount
	DefaultBucketOutboxBytes = 512 << 10
	// Leave room for framing below the 16 MiB replication RPC and Raft command caps.
	MaxBucketOutboxBytes = 12 << 20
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
	receipts     map[string]*spb.Receipt
	receiptBytes int64
	pendingBytes int // encoded Stream.pending fields, rebuilt on restore
}

// A slot retains the last transfer fence even after its data is cleaned up.
type slot struct {
	live        *bucket
	epoch, last uint64
	step        spb.Control_Step
}

// Node configuration and local handles survive every checkpoint restore.
type machineConfig struct {
	data                         *store.Store
	pendingCount                 *atomic.Int64
	reads                        *ttl.Buffer
	observe, rejectOutbox        func(string)
	ttlMillis                    int64
	initial                      uint32
	receiptLimit                 int64
	limit                        int
	bucketBytes                  int
	group, shard, region, master string
	sourceGroupID                string
	target                       string
}

// All access, including reads, is serialized by the Raft owner loop.
// Each group participates in at most one transfer at a time.
type machine struct {
	machineConfig
	clock        uint64
	receiptBytes int64
	slots        [count]slot
	transfer     *spb.Transfer
	export       *spb.Journal
	changeBytes  int // encoded Journal.changes fields
	staging      *bucket
	applied      uint64
	ready        bool

	// A lost source view aborts reads, never a committed state transition.
	pages                []exportPage
	base                 uint64
	nextPage, totalPages uint32
}

// StoreConfig reports effective limits and version policy, including defaults resolved by Store.
func StoreConfig(c store.Config) *spb.StoreConfig {
	return &spb.StoreConfig{
		MaxBytes: c.MaxBytes, MaxVersions: int64(c.MaxVersions), MaxValueBytes: int64(c.MaxValueBytes),
		StaleVersionPolicy: string(c.StaleVersionPolicy),
	}
}

// Peers must agree on limits, version policy and replication source
// after an election, including while a bucket transfer waits for evictions.
func (m *machine) RaftConfig() string {
	c := m.data.Config()
	config := fmt.Sprintf("sharding/v7 %q %q %q %q %q %q %d %d %d %d %d %d %d",
		m.shard, m.region, m.master, m.target, m.sourceGroupID, c.StaleVersionPolicy,
		c.MaxBytes, c.MaxVersions, c.MaxValueBytes, m.limit, m.ttlMillis, m.receiptLimit, m.initial)
	if m.bucketBytes != DefaultBucketOutboxBytes {
		config += fmt.Sprintf(" bucket-outbox-bytes=%d", m.bucketBytes)
	}
	return config
}

// NewMachine binds the bucket protocol to the storage node's existing Store.
// All live buckets share the node's memory budget, LRU and revision sequence.
func NewMachine(data *store.Store, identity *spb.Group, limit int, pending *atomic.Int64) *machine {
	return NewMachineWithBucketLimit(data, identity, limit, 0, pending)
}

// NewMachineWithBucketLimit sets the replicated byte budget per bucket. Zero selects the default.
func NewMachineWithBucketLimit(data *store.Store, identity *spb.Group, limit, bucketBytes int, pending *atomic.Int64) *machine {
	if pending == nil {
		pending = new(atomic.Int64)
	}
	if bucketBytes == 0 {
		bucketBytes = DefaultBucketOutboxBytes
	}
	m := &machine{machineConfig: machineConfig{
		data: data, group: identity.GroupId, shard: identity.ShardId, region: identity.Region,
		master: identity.MasterRegion, sourceGroupID: identity.SourceGroupId, target: identity.TargetRegion,
		limit: limit, bucketBytes: bucketBytes, pendingCount: pending, ttlMillis: identity.TtlMs, receiptLimit: identity.IdempotencyBytes, initial: max(1, identity.InitialShards),
	}}
	for id := range count {
		if m.shard == strconv.Itoa(int(id%m.initial)) {
			m.slots[id] = slot{live: m.emptyBucket(), epoch: 1}
		}
	}
	return m
}

// Bind attaches node-local telemetry and the read buffer before Raft starts.
func (m *machine) Bind(reads *ttl.Buffer, observe, rejectOutbox func(string)) {
	m.reads, m.observe, m.rejectOutbox = reads, observe, rejectOutbox
}

func (m *machine) emptyBucket() *bucket {
	return &bucket{data: m.data, stream: &spb.Stream{}}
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
	// Ownership depends only on group, shard and epoch. Unknown protobuf
	// fields must never let a request bypass the sealed source.
	if m.staging != nil && m.transfer.Bucket == id && r.Epoch == m.transfer.To.Epoch {
		return nil, switching
	}
	if r.Epoch != m.slots[id].epoch {
		return nil, stale
	}
	return m.liveBucket(id)
}

// Internally generated operations already know the bucket ID and have no
// external route to validate. They still respect the cutover fence.
func (m *machine) liveBucket(id uint32) (*bucket, error) {
	if m.export.GetSealed() && m.transfer.Bucket == id {
		return nil, switching
	}
	b := m.slots[id].live
	if b == nil {
		return nil, stale
	}
	return b, nil
}

// Direct node RPCs and batch entries are fenced by the same live slots.
func (m *machine) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	return m.get(m.local(r.GetKey()), r, false)
}

// GetBorrowed returns immutable arena bytes for the node's gRPC encoder only.
func (m *machine) GetBorrowed(_ context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	return m.get(m.local(r.GetKey()), r, true)
}

func (m *machine) get(route *spb.Route, r *pb.GetRequest, borrow bool) (*pb.GetResponse, error) {
	if r.GetKey() == "" {
		return nil, invalid
	}
	b, err := m.lookup(bucketID(r.Key), route)
	if err != nil {
		return nil, err
	}
	peek := b.data.Peek
	if borrow {
		peek = b.data.PeekBorrowed
	}
	v := peek(r.Key, r.Rev)
	res := &pb.GetResponse{Rev: v.Version.Rev, Data: v.Version.Data, LatestRev: v.LatestRev, Status: pb.GetStatus_GET_STATUS_MISS}
	switch v.Status {
	case store.GetHit:
		res.Version = v.Version.Timestamp
		m.reads.Record(r.Key, v.Version.Rev)
		res.Status = pb.GetStatus_GET_STATUS_HIT
	case store.GetVersionNotFound:
		res.Status = pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND
	}
	return res, nil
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
		if _, err := m.liveBucket(bucketID(r.Key)); err != nil {
			return err
		}
	}
	return nil
}

func (m *machine) ReadBucket(q *spb.Query) (*spb.Result, error) {
	switch r := q.Request.(type) {
	case *spb.Query_Get:
		res, err := m.get(q.Route, r.Get, false)
		if err != nil {
			return nil, err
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
		m.pendingCount.Add(int64(len(b.stream.Pending) - before))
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
	if key == "" || c.ExpiresAtUnixMs < 0 {
		return nil, invalid
	}
	id := bucketID(key)
	b, err := m.lookup(id, c.Route)
	if err != nil {
		return nil, err
	}
	if batch := c.GetReplicate(); batch != nil {
		if m.region == m.master || proto.Size(batch) > m.bucketBytes {
			return nil, invalid
		}
		applied, err := m.replay(b, id, batch)
		if err != nil {
			return nil, err
		}
		if len(applied) > 0 {
			m.recordEvents(id, applied...)
		}
		return &spb.Result{}, nil
	}
	if m.region != m.master {
		return nil, status.Error(codes.FailedPrecondition, "client mutations require master region")
	}

	var events []*spb.Event
	out := &spb.Result{}
	if put := c.GetPut(); put != nil {
		res, err := b.data.PutVersionedPlanned(key, put.Data, put.ExpectedRev, put.Version, c.ExpiresAtUnixMs, func(p store.PutPlan) error {
			events = appendWrite(nil, put, p)
			return m.admit(appendEvictions(events, p.OnImport))
		})
		if errors.Is(err, store.ErrRevisionsExhausted) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		if err != nil {
			return nil, err
		}
		out.Put = putResponse(res)
	} else {
		rev := c.GetDelete().Rev
		events = []*spb.Event{{Key: key, Delete: true, Rev: rev}}
		out.Delete = &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_NOT_FOUND}
		deleted, err := b.data.DeletePlanned(key, rev, func(onImport []string) error {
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

func appendWrite(events []*spb.Event, put *pb.PutRequest, p store.PutPlan) []*spb.Event {
	return append(appendEvictions(events, p.Evicted), &spb.Event{
		Key: put.Key, Data: put.Data, Rev: p.Rev, Version: p.Timestamp, Retained: uint32(p.Retained), ExpiresAtUnixMs: p.ExpiresAt,
	})
}

func putResponse(res store.PutResult) *pb.PutResponse {
	out := &pb.PutResponse{Rev: res.Rev, Status: pb.PutStatus_PUT_STATUS_OK}
	switch res.Status {
	case store.PutIgnored:
		out.Status = pb.PutStatus_PUT_STATUS_IGNORED
	case store.PutConflict:
		out.Status = pb.PutStatus_PUT_STATUS_CONFLICT
	case store.PutTooLarge:
		out.Status = pb.PutStatus_PUT_STATUS_TOO_LARGE
	}
	return out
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
		m.recordEvents(bucket, change)
	}
	if m.target != "" {
		m.pendingCount.Add(int64(len(events)))
	}
}

func (m *machine) advance(b *bucket, e *spb.Event) {
	b.stream.Sequence = e.Sequence
	if m.target != "" {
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
		if e.GetKey() == "" || e.ExpiresAtUnixMs < 0 || bucketID(e.Key) != id || e.StreamId != stream ||
			e.Sequence == 0 || e.Sequence != first+uint64(i) {
			return nil, status.Error(codes.FailedPrecondition, "unexpected stream or sequence gap")
		}
	}
	last := events[len(events)-1].Sequence
	if last <= b.stream.Sequence {
		return nil, nil
	}
	events = events[b.stream.Sequence-(first-1):]
	// A transfer can replay into an outbound stream with a smaller budget.
	if m.target != "" && b.pendingBytes+pendingSize(events...)+streamHeaderSize(b.stream, last) > m.bucketBytes {
		return nil, status.Error(codes.ResourceExhausted, "bucket outbox exceeds limit")
	}
	changes := make([]store.ReplicaChange, len(events))
	for i, e := range events {
		changes[i] = store.ReplicaChange{
			Key: e.Key, Version: store.Version{Rev: e.Rev, Data: e.Data, Timestamp: e.Version},
			Retained: e.Retained, Delete: e.Delete, ExpiresAt: e.ExpiresAtUnixMs,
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
