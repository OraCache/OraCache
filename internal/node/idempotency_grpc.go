package node

import (
	"context"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
)

func (n *Node) identifyProtectedResult(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	out, err := handler(ctx, req)
	if err != nil || !shardraft.HasIdempotencyKey(req) {
		return out, err
	}
	by := &pb.ServedBy{Region: n.cfg.Region, Instance: n.cfg.NodeID}
	switch reply := out.(type) {
	case *pb.PutResponse:
		reply.ServedBy = by
	case *pb.DeleteResponse:
		reply.ServedBy = by
	case *pb.BatchPutResponse:
		for _, item := range reply.Items {
			item.ServedBy = by
		}
	}
	return out, nil
}
