package sharding

import (
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	rpb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/ttl"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ shardraft.TTLStateMachine = (*machine)(nil)

func (m *machine) PutWithExpiration(r *rpb.PutWithExpirationRequest) (*pb.PutResponse, error) {
	out, err := m.ApplyBucket(&spb.Command{Route: m.local(r.Request.Key), ExpiresAtUnixMs: r.ExpiresAtUnixMs, Request: &spb.Command_Put{Put: r.Request}})
	return out.GetPut(), err
}

func (m *machine) LastRevision() uint64 { return m.data.LastRevision() }

func (m *machine) BatchPutWithExpiration(r *rpb.BatchPutWithExpirationRequest) (*pb.BatchPutResponse, error) {
	if err := m.CheckBatch(r.Request); err != nil {
		return nil, err
	}
	start := m.LastRevision()
	out := &pb.BatchPutResponse{}
	for _, put := range r.Request.Items {
		res, err := m.PutWithExpiration(&rpb.PutWithExpirationRequest{Request: put, ExpiresAtUnixMs: r.ExpiresAtUnixMs})
		if err != nil {
			return nil, shardraft.PartialBatchError(len(out.Items), int(m.LastRevision()-start), err)
		}
		out.Items = append(out.Items, res)
	}
	return out, nil
}

// Only the master expires keys. Do not disturb the reserved LRU victims
// between final import and activation. Both background workers retry.
func (m *machine) allowMaintenance() error {
	if m.region != m.master {
		return status.Error(codes.FailedPrecondition, "TTL requires master region")
	}
	if m.ready {
		return switching
	}
	return nil
}

func (m *machine) TouchBatch(r *rpb.TouchBatchRequest) (*rpb.TouchBatchResponse, error) {
	if err := m.allowMaintenance(); err != nil {
		return nil, err
	}
	if r.GetExpiresAtUnixMs() <= 0 || len(r.Touches) == 0 || len(r.Touches) > ttl.MaxBatchSize {
		return nil, invalid
	}
	for _, t := range r.Touches {
		id := bucketID(t.Key)
		if _, err := m.liveBucket(id); err != nil {
			continue // observation made before cutover
		}
		if ok, _ := m.data.TouchWithExpiration(t.Key, t.ObservedRev, r.ExpiresAtUnixMs); ok && m.export != nil && m.transfer.Bucket == id {
			m.record(id, &spb.Change{Effect: &spb.Change_Touch{Touch: &spb.Touch{Key: t.Key, ObservedRev: t.ObservedRev, ExpiresAtUnixMs: r.ExpiresAtUnixMs}}})
		}
	}
	return &rpb.TouchBatchResponse{}, nil
}

func (m *machine) Expire(r *rpb.ExpireRequest) (*rpb.ExpireResponse, error) {
	if err := m.allowMaintenance(); err != nil {
		return nil, err
	}
	if r.GetCutoffUnixMs() <= 0 || r.Limit == 0 || r.Limit > ttl.MaxBatchSize {
		return nil, invalid
	}
	limit := min(int(r.Limit), m.outboxSpace())
	if limit <= 0 {
		return nil, waitForOutbox
	}
	// Expirations are independent. Keep the LRU prefix within each stream
	// but skip a full or sealed bucket for the rest of this pass.
	var projected [count]streamProjection
	var blocked [count]bool
	var refused error
	var events []*spb.Event
	keys, err := m.data.ExpireIf(r.CutoffUnixMs, limit, func(key string) bool {
		id := bucketID(key)
		if blocked[id] {
			return false
		}
		e := &spb.Event{Key: key, Delete: true}
		p, err := m.projectEvent(id, projected[id], e)
		if err != nil {
			blocked[id] = true
			refused = err
			return false
		}
		projected[id] = p
		events = append(events, e)
		return true
	})
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 && refused != nil {
		return nil, refused
	}
	m.publish(events)
	return &rpb.ExpireResponse{ExpiredKeys: keys}, nil
}
