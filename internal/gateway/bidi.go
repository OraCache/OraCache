package gateway

import (
	"context"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/bidi"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// A failed stream is never reused. Only a new forward attempt can open another.
type pipeClient struct {
	pb.CacheGatewayClient
	client  bidi.PipeClient
	ctx     context.Context
	cancel  context.CancelFunc
	sending chan struct{}
	stream  bidi.Pipe_RunClient
	mu      sync.Mutex
	seq     uint64
	limit   int
	pending map[uint64]chan *pipeReply
}

// Called with f.mu held. Open lazily, outside the forwarder's lock.
func (f *Forwarder) cacheClient(c *grpc.ClientConn) pb.CacheGatewayClient {
	if !f.Bidi {
		return pb.NewCacheGatewayClient(c)
	}
	if p := f.pipes[c]; p != nil && p.ctx.Err() == nil {
		return p
	}
	if f.pipes == nil {
		f.pipes = make(map[*grpc.ClientConn]*pipeClient)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &pipeClient{
		CacheGatewayClient: pb.NewCacheGatewayClient(c), client: bidi.NewPipeClient(c),
		ctx: ctx, cancel: cancel, sending: make(chan struct{}, 1),
		limit:   orDefault(f.BidiPending, bidi.MaxPending),
		pending: make(map[uint64]chan *pipeReply),
	}
	f.pipes[c] = p
	return p
}

func (p *pipeClient) receive() {
	defer p.cancel()
	for {
		y := new(pipeReply)
		if err := p.stream.RecvMsg(y); err != nil {
			y.release()
			return
		}
		p.mu.Lock()
		if ch := p.pending[y.Id]; ch != nil {
			delete(p.pending, y.Id)
			ch <- y
		} else {
			y.release()
		}
		p.mu.Unlock()
	}
}

type pipeRouteKey struct{}

var replyChannels = sync.Pool{New: func() any { return make(chan *pipeReply, 1) }}

var errPipeClosed = status.Error(codes.Unavailable, "storage stream interrupted")

func (p *pipeClient) send(ctx context.Context, x *bidi.Request) error {
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-p.ctx.Done():
		return errPipeClosed
	case p.sending <- struct{}{}:
	}
	defer func() { <-p.sending }()
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	// grpc-go has no per-message cancellation for a blocked Send or stream open.
	stop := context.AfterFunc(ctx, p.cancel)
	defer stop()
	if p.stream == nil {
		s, err := p.client.Run(p.ctx, grpc.ForceCodecV2(pipeCodec{encoding.GetCodecV2("proto")}))
		if err != nil {
			p.cancel()
			return errPipeClosed
		}
		p.stream = s
		go p.receive()
	}
	deadline, _ := ctx.Deadline() // forward always bounds each attempt
	x.TimeoutNs = int64(min(time.Until(deadline), bidi.MaxTimeout))
	if x.TimeoutNs <= 0 {
		return status.Error(codes.DeadlineExceeded, "storage attempt expired")
	}
	if err := p.stream.Send(x); err != nil {
		p.cancel()
		return errPipeClosed
	}
	return nil
}

func (p *pipeClient) call(ctx context.Context, x *bidi.Request) (*bidi.Reply, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	x.Route, _ = ctx.Value(pipeRouteKey{}).([]byte)
	if v := md.Get("oracache-route-bin"); len(v) != 0 {
		if len(v) != 1 || x.Route != nil {
			return nil, status.Error(codes.InvalidArgument, "multiple routes")
		}
		x.Route = []byte(v[0])
	}
	p.mu.Lock()
	if len(p.pending) >= p.limit {
		p.mu.Unlock()
		return nil, status.Error(codes.ResourceExhausted, "storage stream full")
	}
	ch := replyChannels.Get().(chan *pipeReply)
	p.seq++
	x.Id = p.seq
	p.pending[x.Id] = ch
	p.mu.Unlock()
	defer func() {
		// Stop delivery before draining a reply that raced cancellation or Send failure.
		p.mu.Lock()
		delete(p.pending, x.Id)
		p.mu.Unlock()
		select {
		case y := <-ch:
			y.release()
		default:
		}
		replyChannels.Put(ch)
	}()
	if err := p.send(ctx, x); err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-p.ctx.Done():
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, errPipeClosed
	case y := <-ch:
		defer y.release()
		if y.Code != 0 {
			return nil, status.FromProto(&spb.Status{Code: y.Code, Message: y.Message, Details: y.Details}).Err()
		}
		if (x.Get == nil) != (y.Get == nil) || (x.Put == nil) != (y.Put == nil) {
			return nil, status.Error(codes.Internal, "invalid storage reply")
		}
		y.handoff(ctx)
		return &y.Reply, nil
	}
}

func (p *pipeClient) Get(ctx context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	y, err := p.call(ctx, &bidi.Request{Get: r})
	return y.GetGet(), err
}

func (p *pipeClient) Put(ctx context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	y, err := p.call(ctx, &bidi.Request{Put: r})
	return y.GetPut(), err
}
