package shardraft

import (
	"context"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var _ pb.CacheGatewayClient = (*Instance)(nil)

func (n *Instance) MaxRequestBytes() int {
	return n.cfg.MaxCommandBytes - commandHeader
}

func (n *Instance) call(ctx context.Context, op operation, message proto.Message, opts []grpc.CallOption) (proto.Message, error) {
	return n.callMode(ctx, op, message, opts, false)
}

func (n *Instance) callMode(ctx context.Context, op operation, message proto.Message, opts []grpc.CallOption, borrow bool) (proto.Message, error) {
	// Transport options cannot be implemented faithfully by an in-process API.
	// Reject explicitly rather than silently ignoring headers, credentials, etc.
	if len(opts) != 0 {
		return nil, status.Error(codes.InvalidArgument, "gRPC call options require a network CacheGatewayClient")
	}
	if err := validateRequest(message); err != nil {
		return nil, err
	}
	idempotent := HasIdempotencyKey(message)
	if idempotent {
		if err := n.validatePartition(message); err != nil {
			return nil, err
		}
	}
	data, framed, err := frameRequest(op, message, n.cfg.MaxCommandBytes)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, n.cfg.RequestTimeout)
	defer cancel()
	if !n.Status().Running {
		return nil, unavailable("instance is not running")
	}
	r := request{ctx: ctx, op: op, data: data, idempotent: idempotent, framed: framed, borrow: borrow, reply: make(chan result, 1)}
	select {
	case n.requests <- r:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-n.stop:
		return nil, unavailable("instance stopping")
	case <-n.done:
		return nil, unavailable("instance stopped")
	}
	select {
	case response := <-r.reply:
		return response.message, response.err
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-n.done:
		return nil, unavailable("instance stopped; proposed writes may have committed")
	}
}

// frameRequest marshals message. Proposed operations are marshalled with
// MarshalAppend straight behind a reserved commandHeader, so the Raft proposal
// needs no second copy of the payload; the header is filled in once the proposal
// ID is known (putCommandHeader). The result is byte-identical to
// encodeCommand(op, id, proto.Marshal(message)). Reads are never proposed and
// stay unframed. The command-size limit applies to the marshalled message.
func frameRequest(op operation, message proto.Message, maxCommandBytes int) (data []byte, framed bool, err error) {
	size := proto.Size(message)
	if size > maxCommandBytes-commandHeader {
		return nil, false, status.Error(codes.ResourceExhausted, "request exceeds command-size limit")
	}
	framed = op != opGet && op != opBatchGet && op != opBucketQuery && op != opReadOutbox && op != opProbeSnapshot
	head := 0
	if framed {
		head = commandHeader
	}
	data, err = proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(make([]byte, head, head+size), message)
	if err != nil {
		return nil, false, status.Error(codes.InvalidArgument, err.Error())
	}
	return data, framed, nil
}

func (n *Instance) Get(ctx context.Context, r *pb.GetRequest, opts ...grpc.CallOption) (*pb.GetResponse, error) {
	out, err := n.call(ctx, opGet, r, opts)
	if err != nil {
		return nil, err
	}
	return out.(*pb.GetResponse), nil
}
func (n *Instance) Put(ctx context.Context, r *pb.PutRequest, opts ...grpc.CallOption) (*pb.PutResponse, error) {
	out, err := n.call(ctx, opPut, r, opts)
	if err != nil {
		return nil, err
	}
	return out.(*pb.PutResponse), nil
}
func (n *Instance) Delete(ctx context.Context, r *pb.DeleteRequest, opts ...grpc.CallOption) (*pb.DeleteResponse, error) {
	out, err := n.call(ctx, opDelete, r, opts)
	if err != nil {
		return nil, err
	}
	return out.(*pb.DeleteResponse), nil
}
func (n *Instance) BatchGet(ctx context.Context, r *pb.BatchGetRequest, opts ...grpc.CallOption) (*pb.BatchGetResponse, error) {
	out, err := n.call(ctx, opBatchGet, r, opts)
	if err != nil {
		return nil, err
	}
	return out.(*pb.BatchGetResponse), nil
}
func (n *Instance) BatchPut(ctx context.Context, r *pb.BatchPutRequest, opts ...grpc.CallOption) (*pb.BatchPutResponse, error) {
	out, err := n.call(ctx, opBatchPut, r, opts)
	if err != nil {
		return nil, err
	}
	return out.(*pb.BatchPutResponse), nil
}

// BorrowingStateMachine is an optional StateMachine extension. GetBorrowed is
// Get without the payload copy: GetResponse.Data may alias immutable state and
// must never be modified. It is reachable only through Instance.GetBorrowed.
type BorrowingStateMachine interface {
	GetBorrowed(context.Context, *pb.GetRequest) (*pb.GetResponse, error)
}

// GetBorrowed is Get, except that a hit's payload may alias the state machine's
// immutable storage (when it implements BorrowingStateMachine) instead of being
// copied. Read mode, validation, limits and errors are identical to Get.
//
// This is NOT a general API. The caller must marshal the response and drop it
// without modifying, appending to or retaining Data, and without handing it to
// code that might. Its only intended user is a dedicated gRPC registration whose
// interceptor chain is known to be read-only; everything else must use Get.
func (n *Instance) GetBorrowed(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	out, err := n.callMode(ctx, opGet, r, nil, true)
	if err != nil {
		return nil, err
	}
	return out.(*pb.GetResponse), nil
}

// GatewayServer adapts the client-shaped API to the generated server interface.
// The host owns grpc.Server and its listener. It must allow messages large
// enough for the public batch contract (e.g. grpc.MaxRecvMsgSize(16 << 20)).
// Responses are owned by the caller and may be freely mutated by middleware.
func GatewayServer(client pb.CacheGatewayClient) pb.CacheGatewayServer {
	return &gatewayServer{client: client}
}

type gatewayServer struct {
	pb.UnimplementedCacheGatewayServer
	client pb.CacheGatewayClient
}

func (s *gatewayServer) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	return s.client.Get(ctx, r)
}
func (s *gatewayServer) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	return s.client.Put(ctx, r)
}
func (s *gatewayServer) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	return s.client.Delete(ctx, r)
}
func (s *gatewayServer) BatchGet(ctx context.Context, r *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	return s.client.BatchGet(ctx, r)
}
func (s *gatewayServer) BatchPut(ctx context.Context, r *pb.BatchPutRequest) (*pb.BatchPutResponse, error) {
	return s.client.BatchPut(ctx, r)
}
