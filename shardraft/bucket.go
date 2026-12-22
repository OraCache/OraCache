package shardraft

import (
	"context"
	"time"

	pb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/protobuf/proto"
)

// BucketStateMachine extends a cache with routed operations and bucket moves.
// Queries require ReadIndex even when ordinary reads are configured as Local.
type BucketStateMachine interface {
	ReadBucket(*pb.Query) (*pb.Result, error)
	ApplyBucket(*pb.Command) (*pb.Result, error)
}

// BucketCommandSize includes the proposal header added by encodeCommand.
func BucketCommandSize(r *pb.Command) int {
	return commandHeader + proto.Size(r)
}

func (n *Instance) ReadBucket(ctx context.Context, r *pb.Query) (*pb.Result, error) {
	out, err := n.call(ctx, opBucketQuery, r, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.Result), nil
}

func (n *Instance) ApplyBucket(ctx context.Context, r *pb.Command) (*pb.Result, error) {
	// Only the receiving leader can propose the request. Replicate its
	// absolute deadline so apply and subsequent moves never consult a clock.
	if r.GetPut() != nil && n.cfg.TTL > 0 {
		r = &pb.Command{Route: r.Route, Request: r.Request, ExpiresAtUnixMs: time.Now().Add(n.cfg.TTL).UnixMilli()}
	}
	out, err := n.call(ctx, opBucketCommand, r, nil)
	if err != nil {
		return nil, err
	}
	return out.(*pb.Result), nil
}
