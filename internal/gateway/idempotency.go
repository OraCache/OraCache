package gateway

import (
	"context"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
)

// PutIdempotent forwards the same mutation on a guaranteed NOT_LEADER refusal.
func (f *Forwarder) PutIdempotent(ctx context.Context, req *pb.PutIdempotentRequest) (*pb.PutResponse, error) {
	p, err := f.partitionOf(req.GetPut().GetKey())
	if err != nil {
		return nil, err
	}
	var out *pb.PutResponse
	err = f.forward(ctx, p, true, "put_idempotent", func(ctx context.Context, c pb.CacheGatewayClient, addr string) (err error) {
		out, err = c.PutIdempotent(ctx, req)
		if err == nil && out.ServedBy == nil {
			out.ServedBy = f.served(addr, true, p)
		}
		return err
	})
	return out, err
}

// DeleteIdempotent forwards a protected deletion to the master Partition.
func (f *Forwarder) DeleteIdempotent(ctx context.Context, req *pb.DeleteIdempotentRequest) (*pb.DeleteResponse, error) {
	p, err := f.partitionOf(req.GetDelete().GetKey())
	if err != nil {
		return nil, err
	}
	var out *pb.DeleteResponse
	err = f.forward(ctx, p, true, "delete_idempotent", func(ctx context.Context, c pb.CacheGatewayClient, addr string) (err error) {
		out, err = c.DeleteIdempotent(ctx, req)
		if err == nil && out.ServedBy == nil {
			out.ServedBy = f.served(addr, true, p)
		}
		return err
	})
	return out, err
}

// BatchPutIdempotent routes the entire ordered batch to one master Partition.
func (f *Forwarder) BatchPutIdempotent(ctx context.Context, req *pb.BatchPutIdempotentRequest) (*pb.BatchPutResponse, error) {
	keys := make([]string, len(req.GetItems()))
	for i, item := range req.GetItems() {
		keys[i] = item.GetKey()
	}
	p, err := f.batchPartition(keys)
	if err != nil {
		return nil, err
	}
	var out *pb.BatchPutResponse
	err = f.forward(ctx, p, true, "batch_put_idempotent", func(ctx context.Context, c pb.CacheGatewayClient, addr string) (err error) {
		out, err = c.BatchPutIdempotent(ctx, req)
		if err == nil {
			for _, item := range out.Items {
				if item.ServedBy == nil {
					item.ServedBy = f.served(addr, true, p)
				}
			}
		}
		return err
	})
	return out, err
}
