package shardraft

import (
	"context"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TTLStateMachine applies TTL commands and updates LRU on committed touches.
type TTLStateMachine interface {
	PutWithExpiration(*spb.PutWithExpirationRequest) (*pb.PutResponse, error)
	BatchPutWithExpiration(*spb.BatchPutWithExpirationRequest) (*pb.BatchPutResponse, error)
	TouchBatch(*spb.TouchBatchRequest) (*spb.TouchBatchResponse, error)
	Expire(*spb.ExpireRequest) (*spb.ExpireResponse, error)
}

func (n *Instance) PutWithExpiration(ctx context.Context, req *spb.PutWithExpirationRequest) (*pb.PutResponse, error) {
	out, err := n.call(ctx, opPutWithExpiration, req, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.PutResponse), nil
}

func (n *Instance) BatchPutWithExpiration(ctx context.Context, req *spb.BatchPutWithExpirationRequest) (*pb.BatchPutResponse, error) {
	out, err := n.call(ctx, opBatchPutWithExpiration, req, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.BatchPutResponse), nil
}

func (n *Instance) TouchBatch(ctx context.Context, req *spb.TouchBatchRequest) (*spb.TouchBatchResponse, error) {
	out, err := n.call(ctx, opTouchBatch, req, nil)
	if err != nil {
		return nil, err
	}
	return out.(*spb.TouchBatchResponse), nil
}

func (n *Instance) Expire(ctx context.Context, req *spb.ExpireRequest) (*spb.ExpireResponse, error) {
	out, err := n.call(ctx, opExpire, req, nil)
	if err != nil {
		return nil, err
	}
	return out.(*spb.ExpireResponse), nil
}

// prepareTTLWrite runs on the leader's owner loop before proposal.
// The resulting deadline becomes part of the replicated command.
func (n *Instance) prepareTTLWrite(r request) (request, error) {
	if n.cfg.TTL == 0 || (r.op != opPut && r.op != opBatchPut) {
		return r, nil
	}

	message, err := decodeRequest(r.op, r.body())
	if err != nil {
		return r, err
	}

	deadline := time.Now().Add(n.cfg.TTL).UnixMilli()
	if deadline <= 0 {
		return r, status.Error(codes.Internal, "cannot calculate expiration deadline")
	}

	var command proto.Message
	var op operation

	switch message := message.(type) {
	case *pb.PutRequest:
		op = opPutWithExpiration
		command = &spb.PutWithExpirationRequest{
			Request:         message,
			ExpiresAtUnixMs: deadline,
		}
	case *pb.BatchPutRequest:
		op = opBatchPutWithExpiration
		command = &spb.BatchPutWithExpirationRequest{
			Request:         message,
			ExpiresAtUnixMs: deadline,
		}
	default:
		return r, status.Error(codes.Internal, "unexpected TTL write request")
	}

	if proto.Size(command) > n.cfg.MaxCommandBytes-commandHeader {
		return r, status.Error(
			codes.ResourceExhausted,
			"TTL write exceeds command-size limit",
		)
	}

	data, err := proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(r.data[:commandHeader], command)
	if err != nil {
		return r, status.Error(codes.Internal, "cannot encode TTL write")
	}

	r.op = op
	r.data = data
	return r, nil
}
