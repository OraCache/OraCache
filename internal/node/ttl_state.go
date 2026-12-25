package node

import (
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"github.com/OraCache/oracache/internal/ttl"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ shardraft.TTLStateMachine = (*StateMachine)(nil)

func (m *StateMachine) requireTTLMaster() error {
	if m.replication.Config().SourceRegion != "" {
		return status.Error(codes.FailedPrecondition, "TTL/LRU commands require the master region")
	}
	return nil
}

func (m *StateMachine) PutWithExpiration(r *spb.PutWithExpirationRequest) (*pb.PutResponse, error) {
	if err := m.requireTTLMaster(); err != nil {
		return nil, err
	}
	if r == nil || r.Request == nil || r.ExpiresAtUnixMs <= 0 {
		return nil, status.Error(codes.InvalidArgument, "put request and positive expiration deadline are required")
	}
	return m.put(r.Request, r.ExpiresAtUnixMs)
}

func (m *StateMachine) LastRevision() uint64 { return m.s.LastRevision() }

func (m *StateMachine) BatchPutWithExpiration(r *spb.BatchPutWithExpirationRequest) (*pb.BatchPutResponse, error) {
	if err := m.requireTTLMaster(); err != nil {
		return nil, err
	}
	if r == nil || r.Request == nil || r.ExpiresAtUnixMs <= 0 {
		return nil, status.Error(codes.InvalidArgument, "batch put request and positive expiration deadline are required")
	}
	if len(r.Request.Items) > ttl.MaxBatchSize {
		return nil, status.Error(codes.InvalidArgument, "batch exceeds 1000 items")
	}

	for _, item := range r.Request.Items {
		if item == nil || item.Key == "" {
			return nil, errEmptyKey
		}
	}

	start := m.LastRevision()
	out := &pb.BatchPutResponse{Items: make([]*pb.PutResponse, 0, len(r.Request.Items))}
	for _, item := range r.Request.Items {
		res, err := m.put(item, r.ExpiresAtUnixMs)
		if err != nil {
			return nil, shardraft.PartialBatchError(len(out.Items), int(m.LastRevision()-start), err)
		}
		out.Items = append(out.Items, res)
	}
	return out, nil
}

func (m *StateMachine) TouchBatch(r *spb.TouchBatchRequest) (*spb.TouchBatchResponse, error) {
	if err := m.requireTTLMaster(); err != nil {
		return nil, err
	}
	if r == nil || r.ExpiresAtUnixMs <= 0 || len(r.Touches) == 0 || len(r.Touches) > ttl.MaxBatchSize {
		return nil, status.Error(codes.InvalidArgument, "invalid touch batch")
	}

	for _, touch := range r.Touches {
		if touch == nil || touch.Key == "" || touch.ObservedRev == 0 {
			return nil, status.Error(codes.InvalidArgument, "touch requires a nonempty key and an observed revision")
		}
	}

	for _, touch := range r.Touches {
		_, err := m.s.TouchWithExpiration(touch.Key, touch.ObservedRev, r.ExpiresAtUnixMs)
		if err != nil {
			return nil, err
		}
	}
	return &spb.TouchBatchResponse{}, nil
}

func (m *StateMachine) Expire(r *spb.ExpireRequest) (*spb.ExpireResponse, error) {
	if err := m.requireTTLMaster(); err != nil {
		return nil, err
	}
	if r == nil || r.CutoffUnixMs <= 0 || r.Limit == 0 || r.Limit > ttl.MaxBatchSize {
		return nil, status.Error(codes.InvalidArgument, "invalid expiration request")
	}

	limit := int(r.Limit)
	cfg := m.replication.Config()
	if len(cfg.TargetRegions) != 0 && limit > cfg.OutboxLimit {
		limit = cfg.OutboxLimit
	}

	keys, err := m.s.ExpireWithAdmission(r.CutoffUnixMs, limit, m.replication.EnqueueDeletes)
	if err != nil {
		return nil, err
	}

	m.updateOutboxMetrics()
	return &spb.ExpireResponse{ExpiredKeys: keys}, nil
}
