package node

import (
	"context"
	"io"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Both transports must run the same checks and count each logical RPC once.
func (n *Node) cacheInterceptor(metrics grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		return metrics(ctx, req, info, func(ctx context.Context, req any) (any, error) {
			return n.requireCacheRoute(ctx, req, info, func(ctx context.Context, req any) (any, error) {
				return n.identifyProtectedResult(ctx, req, info, h)
			})
		})
	}
}

type pipeServer struct {
	bidi.UnimplementedPipeServer
	cache     pb.CacheGatewayServer
	intercept grpc.UnaryServerInterceptor
}

func (p *pipeServer) Run(s bidi.Pipe_RunServer) error {
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	replies := make(chan *bidi.Reply)
	done := make(chan error, 1)
	go func() {
		slots := make(chan struct{}, bidi.MaxPending)
		var workers sync.WaitGroup
		for {
			x, err := s.Recv()
			if err == io.EOF {
				workers.Wait()
				done <- nil
				return
			}
			if err != nil {
				done <- err
				return
			}
			if x.Id == 0 || x.TimeoutNs <= 0 || x.TimeoutNs > int64(bidi.MaxTimeout) || (x.Get == nil) == (x.Put == nil) {
				done <- status.Error(codes.InvalidArgument, "invalid storage request")
				return
			}
			deadline := time.Now().Add(time.Duration(x.TimeoutNs))
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			workers.Go(func() {
				defer func() { <-slots }()
				y := p.handle(ctx, x, deadline)
				select {
				case replies <- y:
				case <-ctx.Done():
				}
			})
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-done:
			return err
		case y := <-replies:
			if err := s.Send(y); err != nil {
				return err
			}
		}
	}
}

func (p *pipeServer) handle(parent context.Context, x *bidi.Request, deadline time.Time) *bidi.Reply {
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	y := &bidi.Reply{Id: x.Id}
	if ctx.Err() != nil {
		y.Code = int32(status.FromContextError(ctx.Err()).Code())
		return y
	}
	md := metadata.MD{}
	if len(x.Route) > 0 {
		md.Set("oracache-route-bin", string(x.Route))
	}
	ctx = metadata.NewIncomingContext(ctx, md)
	info := &grpc.UnaryServerInfo{Server: p.cache, FullMethod: pb.CacheGateway_Get_FullMethodName}
	var req any = x.Get
	if x.Put != nil {
		req = x.Put
		info.FullMethod = pb.CacheGateway_Put_FullMethodName
	}
	out, err := p.intercept(ctx, req, info, func(ctx context.Context, _ any) (any, error) {
		if x.Get != nil {
			return p.cache.Get(ctx, x.Get)
		}
		return p.cache.Put(ctx, x.Put)
	})
	if err != nil {
		st := status.Convert(err).Proto()
		y.Code, y.Message, y.Details = st.Code, st.Message, st.Details
	} else if x.Get != nil {
		y.Get = out.(*pb.GetResponse)
	} else {
		y.Put = out.(*pb.PutResponse)
	}
	return y
}
