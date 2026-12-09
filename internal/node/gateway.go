package node

import (
	"context"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/shardraft"
)

// borrowedGateway is the storage node's own CacheGateway registration. It is
// the only place that opts in to Instance.GetBorrowed: a hit's payload aliases
// the immutable store arena until gRPC marshals the response.
//
// That is sound only because the node's unary interceptor chain is fixed and
// read-only (cpmetrics.CacheRPCInterceptor reads the status; requireMasterForWrites
// rejects before the handler and never touches responses), and no stats handler
// or codec is installed. Anything that may mutate or retain a response must not
// be added to that chain unless this registration reverts to
// shardraft.GatewayServer, which returns owned values. Every other method
// delegates unchanged to that owning server.
type borrowedGateway struct {
	pb.CacheGatewayServer
	inst *shardraft.Instance
}

func newBorrowedGateway(inst *shardraft.Instance) pb.CacheGatewayServer {
	return &borrowedGateway{CacheGatewayServer: shardraft.GatewayServer(inst), inst: inst}
}

func (g *borrowedGateway) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	return g.inst.GetBorrowed(ctx, r)
}
