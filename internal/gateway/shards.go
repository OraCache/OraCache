package gateway

import (
	"context"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
)

// ShardAdmin forwards administration to the single controller shared by all
// Gateways. A client timeout never cancels a plan that CP already accepted.
type ShardAdmin struct {
	spb.UnimplementedShardAdminServer
	Client spb.ShardAdminClient
}

func (a *ShardAdmin) AddShard(ctx context.Context, r *spb.AddShardRequest) (*spb.Operation, error) {
	return a.Client.AddShard(ctx, r)
}
func (a *ShardAdmin) RemoveShard(ctx context.Context, r *spb.RemoveShardRequest) (*spb.Operation, error) {
	return a.Client.RemoveShard(ctx, r)
}
func (a *ShardAdmin) GetOperation(ctx context.Context, r *spb.GetOperationRequest) (*spb.Operation, error) {
	return a.Client.GetOperation(ctx, r)
}
func (a *ShardAdmin) GetConfig(ctx context.Context, r *spb.GetConfigRequest) (*spb.Topology, error) {
	return a.Client.GetConfig(ctx, r)
}
func (a *ShardAdmin) GetCandidates(ctx context.Context, r *spb.GetCandidatesRequest) (*spb.GetCandidatesResponse, error) {
	return a.Client.GetCandidates(ctx, r)
}
