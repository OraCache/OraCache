package sharding

import (
	"bytes"
	"errors"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/mutation"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The first key owns the batch receipt. A split batch cannot be executed
// again until all its keys belong to a single group.
func (m *machine) ApplyIdempotent(req proto.Message, clock uint64, budget int64) (proto.Message, error) {
	var route *spb.Route
	req, deadline := mutation.UnwrapTTL(req)
	if r, ok := req.(*spb.Command); ok {
		route, deadline = r.Route, r.ExpiresAtUnixMs
		if route == nil {
			return nil, stale
		}
		if r.GetPut() != nil {
			req = r.GetPut()
		} else {
			req = r.GetDelete()
		}
	}
	if m.region != m.master || deadline < 0 {
		return nil, invalid
	}
	r, err := mutation.Identify(req)
	if err != nil {
		return nil, err
	}
	key := r.Delete.GetKey()
	batch, isBatch := req.(*pb.BatchPutRequest)
	if isBatch {
		if err := m.CheckBatch(batch); err != nil {
			return nil, err
		}
	}
	if len(r.Puts) > 0 {
		key = r.Puts[0].Key
	}
	id := bucketID(key)
	owner := route
	if owner == nil {
		owner = m.local(key)
	}
	b, err := m.lookup(id, owner)
	if err != nil {
		return nil, err
	}

	reply := func(out proto.Message) proto.Message {
		if route == nil {
			return out
		}
		if put, ok := out.(*pb.PutResponse); ok {
			return &spb.Result{Put: put}
		}
		return &spb.Result{Delete: out.(*pb.DeleteResponse)}
	}
	if prev := b.receipts[r.ID]; prev != nil && bytes.Equal(prev.Fingerprint, r.Fingerprint[:]) {
		if err := proto.Unmarshal(prev.Response, r.Reply); err != nil {
			return nil, err
		}
		m.count("replay")
		return reply(r.Reply), nil
	}
	for i := range m.slots {
		if other := m.slots[i].live; other != nil && other.receipts[r.ID] != nil {
			m.count("key_conflict")
			return nil, mutation.Reused()
		}
	}
	if mutation.RecordCost(r.MaxResponse) > min(m.receiptLimit, budget)-m.reservedReceipts() {
		m.count("capacity_refused")
		return nil, status.Error(codes.ResourceExhausted, "idempotency registry is full")
	}
	var out proto.Message
	if isBatch {
		out, err = m.protectedBatch(r.Puts, deadline)
	} else {
		cmd := &spb.Command{Route: owner, ExpiresAtUnixMs: deadline}
		if r.Delete != nil {
			cmd.Request = &spb.Command_Delete{Delete: r.Delete}
		} else {
			cmd.Request = &spb.Command_Put{Put: r.Puts[0]}
		}
		var res *spb.Result
		res, err = m.ApplyBucket(cmd)
		if r.Delete != nil {
			out = res.GetDelete()
		} else {
			out = res.GetPut()
		}
	}
	if err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			m.count("capacity_refused")
		}
		return nil, err
	}
	encoded, err := proto.Marshal(out)
	if err != nil {
		return nil, err
	}
	record := &spb.Receipt{Fingerprint: r.Fingerprint[:], Response: encoded, Expires: mutation.ExpiresAt(clock)}
	if !b.remember(r.ID, record, m.receiptLimit) {
		return nil, errors.New("protected response exceeded its preflight reservation")
	}
	m.receiptBytes += mutation.RecordCost(len(encoded))
	if m.export != nil && m.transfer.Bucket == id {
		m.record(id, &spb.Change{Effect: &spb.Change_Remember{Remember: &spb.Remember{Id: r.ID, Receipt: record}}})
	}
	return reply(out), nil
}

func (m *machine) count(outcome string) {
	if m.observe != nil {
		m.observe(outcome)
	}
}

func (m *machine) protectedBatch(puts []*pb.PutRequest, deadline int64) (*pb.BatchPutResponse, error) {
	items := make([]store.Write, len(puts))
	for i, p := range puts {
		items[i] = store.Write{Key: p.Key, Data: p.Data, ExpectedRev: p.ExpectedRev, Timestamp: p.Version}
	}
	var events []*spb.Event
	results, err := m.data.PutBatchPlanned(items, deadline, func(plans []store.PutPlan, onImport []string) error {
		for i, plan := range plans {
			if plan.Rev != 0 {
				events = appendWrite(events, puts[i], plan)
			}
		}
		return m.admit(appendEvictions(events, onImport))
	})
	if errors.Is(err, store.ErrRevisionsExhausted) {
		return nil, status.Error(codes.ResourceExhausted, err.Error())
	}
	if err != nil {
		return nil, err
	}
	m.publish(events)
	out := &pb.BatchPutResponse{}
	for _, res := range results {
		out.Items = append(out.Items, putResponse(res))
	}
	return out, nil
}

func (b *bucket) remember(key string, r *spb.Receipt, limit int64) bool {
	cost := mutation.RecordCost(len(r.Response))
	if cost > limit-b.receiptBytes {
		return false
	}
	if b.receipts == nil {
		b.receipts = make(map[string]*spb.Receipt)
	}
	b.receipts[key] = r
	b.receiptBytes += cost
	return true
}

func (b *bucket) expireThrough(cutoff uint64) {
	for id, r := range b.receipts {
		if r.Expires <= cutoff {
			delete(b.receipts, id)
			b.receiptBytes -= mutation.RecordCost(len(r.Response))
		}
	}
}

func (m *machine) reservedReceipts() int64 {
	if m.ready {
		return m.receiptBytes + m.staging.receiptBytes
	}
	return m.receiptBytes
}

func (m *machine) HasIdempotencyRecords() bool { return m.receiptBytes > 0 }

func (m *machine) ExpireIdempotencyRecords(cutoff uint64) {
	m.clock = cutoff
	for i := range m.slots {
		b, err := m.liveBucket(uint32(i))
		if err != nil || len(b.receipts) == 0 {
			continue
		}
		before := b.receiptBytes
		b.expireThrough(cutoff)
		if before != b.receiptBytes {
			m.receiptBytes -= before - b.receiptBytes
			m.record(uint32(i), &spb.Change{Effect: &spb.Change_ExpireThrough{ExpireThrough: cutoff}})
		}
	}
}

// Logical clocks are independent. Retain the full retry window from
// activation. Receipts frozen for asynchronous checkpoints stay immutable.
func (m *machine) activateReceipts(b *bucket) {
	for id, r := range b.receipts {
		b.receipts[id] = &spb.Receipt{Fingerprint: r.Fingerprint, Response: r.Response, Expires: mutation.ExpiresAt(m.clock)}
	}
	m.receiptBytes += b.receiptBytes
}
