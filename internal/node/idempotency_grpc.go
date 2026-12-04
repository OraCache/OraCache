package node

import (
	"context"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

func (n *Node) identifyProtectedResult(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	out, err := handler(ctx, req)
	if err != nil {
		return nil, err
	}
	switch info.FullMethod {
	case pb.CacheGateway_PutIdempotent_FullMethodName:
		out.(*pb.PutResponse).ServedBy = &pb.ServedBy{Region: n.cfg.Region, Instance: n.cfg.NodeID}
	case pb.CacheGateway_DeleteIdempotent_FullMethodName:
		out.(*pb.DeleteResponse).ServedBy = &pb.ServedBy{Region: n.cfg.Region, Instance: n.cfg.NodeID}
	case pb.CacheGateway_BatchPutIdempotent_FullMethodName:
		by := &pb.ServedBy{Region: n.cfg.Region, Instance: n.cfg.NodeID}
		for _, item := range out.(*pb.BatchPutResponse).Items {
			item.ServedBy = by
		}
	}
	return out, nil
}
