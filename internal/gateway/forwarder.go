package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Forwarder is the stateless forwarding gateway: it implements the public
// CacheGateway API and relays every request to a storage node of the key's
// partition. The Router only resolves addresses; the Forwarder adds bounded
// failover:
//
//   - A changed CP leader hint supersedes learned preferences. Otherwise use
//     the last successful configured replica, then the CP-observed/assigned leader.
//   - NOT_LEADER (a guaranteed pre-proposal refusal) is retried at the Raft
//     leader address from the hint, if any, otherwise at the next replica.
//   - Unavailable and DeadlineExceeded can move reads to another ready
//     replica. For writes either error can follow a successful proposal, so
//     the error is returned as-is and the operation is never replayed.
//   - Total work is bounded by MaxAttempts and one overall Timeout. CP is never
//     contacted on the request path and assignments are never rewritten.
type Forwarder struct {
	pb.UnimplementedCacheGatewayServer

	Router *Router
	// Dial returns a client for a node address. The default dials plaintext gRPC
	// and caches the connection.
	Dial           func(addr string) (pb.CacheGatewayClient, error)
	Bidi           bool          // multiplex single Get/Put on the default dialer only
	BidiPending    int           // maximum outstanding calls per storage stream; zero selects the default
	MaxAttempts    int           // default 12
	Timeout        time.Duration // hard cap on one request; the caller's deadline applies too, earlier wins; default 10s
	AttemptTimeout time.Duration // per forwarded call; default 3s
	Backoff        time.Duration // pause after a full unsuccessful round; default 150ms
	Logger         *slog.Logger
	Metrics        *Metrics
	OnRouteChange  func() // schedules a background refresh for a new leader or bucket owner
	waiting        atomic.Int32

	mu        sync.Mutex
	pipes     map[*grpc.ClientConn]*pipeClient
	conns     map[string]*grpc.ClientConn
	preferred map[forwardRoute]preference
}

// Close releases cached connections.
func (f *Forwarder) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range f.pipes {
		p.cancel()
	}
	for _, c := range f.conns {
		_ = c.Close()
	}
	f.conns = nil
	f.pipes = nil
}

func (f *Forwarder) client(addr string) (pb.CacheGatewayClient, error) {
	if f.Dial != nil {
		return f.Dial(addr)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.conns[addr]; c != nil {
		return f.cacheClient(c), nil
	}
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
		grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20)))
	if err != nil {
		return nil, err
	}
	if f.conns == nil {
		f.conns = map[string]*grpc.ClientConn{}
	}
	f.conns[addr] = c
	return f.cacheClient(c), nil
}

func (f *Forwarder) logger() *slog.Logger {
	if f.Logger != nil {
		return f.Logger
	}
	return slog.Default()
}

func orDefault[T int | time.Duration](v, d T) T {
	if v <= 0 {
		return d
	}
	return v
}

// notLeaderHint returns the leader client address advertised by a NOT_LEADER
// refusal. ok is false for any other error.
func notLeaderHint(err error) (addr string, term uint64, ok bool) {
	st, isStatus := status.FromError(err)
	if !isStatus || st.Code() != codes.FailedPrecondition {
		return "", 0, false
	}
	for _, d := range st.Details() {
		if info, isInfo := d.(*errdetails.ErrorInfo); isInfo && info.Domain == "oracache.shardraft" && info.Reason == "NOT_LEADER" {
			term, _ := strconv.ParseUint(info.Metadata["term"], 10, 64)
			return info.Metadata["address"], term, true
		}
	}
	return "", 0, false
}

// forward runs call against the partition's group until it succeeds, fails with
// a non-retryable error or the bounds are exhausted. Keep the node identity
// from this attempt even if a cutover retires its route during the RPC.
func (f *Forwarder) forward(ctx context.Context, partition uint32, mode routeMode, localOnly bool, operation string, call func(context.Context, pb.CacheGatewayClient, Leader) error) error {
	route, token, err := f.Router.forwardingRoute(partition, mode)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	if localOnly && route.region != f.Router.Region() {
		return status.Error(codes.Unavailable, "local reads are unavailable for this partition")
	}

	var order []string
	seen := map[string]bool{}
	add := func(a string) {
		if a != "" && !seen[a] && route.contains(a) {
			seen[a] = true
			order = append(order, a)
		}
	}
	key := forwardRoute{partition: partition, region: route.region}
	f.mu.Lock()
	pref := f.preferred[key]
	f.mu.Unlock()
	// Only a changed CP observation/config target invalidates learned success.
	// Stamp success with this request's token so an older in-flight request cannot
	// make its preference hide a newer hint.
	if pref.token == token {
		add(pref.address)
	}
	add(route.leader.Address)
	for _, r := range route.replicas {
		add(r.Address)
	}
	if len(order) == 0 {
		return status.Error(codes.Unavailable, "partition has no replicas")
	}

	// Timeout is a hard cap: the earlier of the caller's deadline and Timeout wins.
	timeout := orDefault(f.Timeout, 10*time.Second)
	if d, ok := ctx.Deadline(); !ok || time.Until(d) > timeout {
		var cancelAll context.CancelFunc
		ctx, cancelAll = context.WithTimeout(ctx, timeout)
		defer cancelAll()
	}
	attempts, attemptTimeout, backoff := orDefault(f.MaxAttempts, 12), orDefault(f.AttemptTimeout, 3*time.Second), orDefault(f.Backoff, 150*time.Millisecond)

	var (
		hint    string
		cursor  int
		lastErr error
	)
	reason := "initial"
	for i := 0; i < attempts && ctx.Err() == nil; i++ {
		addr := hint
		if addr == "" {
			addr = order[cursor%len(order)]
			cursor++
		}
		hint = ""
		current, currentToken, err := f.Router.forwardingRoute(partition, mode)
		if err != nil || current.region != key.region {
			break
		}
		node, ok := current.replica(addr)
		if !ok {
			continue
		}
		cl, derr := f.client(addr)
		if derr != nil {
			return status.Error(codes.Internal, derr.Error())
		}
		actx, cancel := context.WithTimeout(ctx, attemptTimeout)
		if f.Metrics != nil {
			f.Metrics.forwards.WithLabelValues(operation, reason).Inc()
		}
		err = call(actx, cl, node)
		cancel()
		if err == nil {
			f.mu.Lock()
			if f.preferred == nil {
				f.preferred = map[forwardRoute]preference{}
			}
			// An older in-flight request must not erase a preference learned
			// after a newer CP observation. Only learn under the current token.
			if _, latest, err := f.Router.forwardingRoute(partition, mode); err == nil && latest == token && currentToken == token {
				f.preferred[key] = preference{address: addr, token: currentToken}
			}
			f.mu.Unlock()
			return nil
		}
		lastErr = err

		f.mu.Lock()
		if pref := f.preferred[key]; pref.address == addr && pref.token == token {
			delete(f.preferred, key)
		}
		f.mu.Unlock()

		wait := false
		if h, term, notLeader := notLeaderHint(err); notLeader {
			reason = "not_leader"
			if f.OnRouteChange != nil {
				f.OnRouteChange()
			}
			if h != "" && h != addr && term >= current.observation.term && current.contains(h) {
				hint = h // follow the actual Raft leader at once
			} else {
				wait = cursor%len(order) == 0 // election in progress: pace the retries
			}
		} else {
			switch status.Code(err) {
			case codes.Unavailable, codes.DeadlineExceeded:
				if mode == masterWrite {
					return err // outcome unknown: never retry automatically
				}
				reason = "read_failover"
				wait = cursor%len(order) == 0
			default:
				return err
			}
		}
		f.logger().Debug("forward retry", "addr", addr, "partition", partition, "error", err)
		if wait {
			select {
			case <-ctx.Done():
			case <-time.After(backoff):
			}
		}
	}
	if lastErr == nil {
		lastErr = ctx.Err()
		if lastErr == nil {
			lastErr = ErrNoLeader
		}
	}
	return status.Error(codes.Unavailable, fmt.Sprintf("no serving leader for partition %d: %v", partition, lastErr))
}

// Retry a single write only when we know it was not applied, including
// route rejections at Raft apply. Keep the original deadline across retries.
func (f *Forwarder) forwardKey(parent context.Context, key string, write, localOnly bool, op string, call func(context.Context, pb.CacheGatewayClient, Leader) error) error {
	ctx, cancel := context.WithTimeout(parent, orDefault(f.Timeout, 10*time.Second))
	defer cancel()
	queued := false
	for {
		p, r, mode, err := f.Router.owner(key, write)
		if err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
		attempt := ctx
		if r != nil {
			encoded, err := proto.Marshal(r)
			if err != nil {
				return err
			}
			if f.Bidi && f.Dial == nil && (op == "get" || op == "put") {
				// The shared stream carries the route in each request, not in gRPC headers.
				attempt = context.WithValue(ctx, pipeRouteKey{}, encoded)
			} else {
				attempt = metadata.AppendToOutgoingContext(ctx, "oracache-route-bin", string(encoded))
			}
		}
		safeToReroute := true
		err = f.forward(attempt, p, mode, localOnly, op, func(ctx context.Context, c pb.CacheGatewayClient, node Leader) error {
			callErr := call(ctx, c, node)
			if write && callErr != nil {
				_, _, safeToReroute = notLeaderHint(callErr)
			}
			return callErr
		})
		if err == nil || r == nil {
			return err
		}
		// The poller may retire p between owner() and address lookup, or
		// after NOT_LEADER. A transport failure on a write is ambiguous even
		// if the map has advanced, so never replay it here.
		if safeToReroute && status.Code(err) == codes.Unavailable && ctx.Err() == nil {
			if _, next, _, err := f.Router.owner(key, write); err == nil && next.GetEpoch() > r.Epoch {
				continue
			}
		}
		if status.Code(err) != codes.FailedPrecondition {
			return err
		}
		switch status.Convert(err).Message() {
		case "STALE_ROUTE", "BUCKET_SWITCHING":
		default:
			return err
		}
		if !queued {
			defer f.waiting.Add(-1)
			if f.waiting.Add(1) > 256 {
				return status.Error(codes.ResourceExhausted, "gateway switch queue full")
			}
			queued = true
		}
		if f.OnRouteChange != nil {
			f.OnRouteChange()
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func (node Leader) servedBy() *pb.ServedBy {
	return &pb.ServedBy{Region: node.Region, Instance: node.NodeID}
}

func (f *Forwarder) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	var out *pb.GetResponse
	err := f.forwardKey(ctx, r.GetKey(), false, r.GetHints().GetLocalOnly(), "get", func(ctx context.Context, c pb.CacheGatewayClient, node Leader) (err error) {
		if out, err = c.Get(ctx, r); err == nil && out.ServedBy == nil {
			out.ServedBy = node.servedBy()
		}
		return err
	})
	return out, err
}

func (f *Forwarder) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	var out *pb.PutResponse
	err := f.forwardKey(ctx, r.GetKey(), true, false, "put", func(ctx context.Context, c pb.CacheGatewayClient, node Leader) (err error) {
		if out, err = c.Put(ctx, r); err == nil && out.ServedBy == nil {
			out.ServedBy = node.servedBy()
		}
		return err
	})
	return out, err
}

func (f *Forwarder) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	var out *pb.DeleteResponse
	err := f.forwardKey(ctx, r.GetKey(), true, false, "delete", func(ctx context.Context, c pb.CacheGatewayClient, node Leader) (err error) {
		if out, err = c.Delete(ctx, r); err == nil && out.ServedBy == nil {
			out.ServedBy = node.servedBy()
		}
		return err
	})
	return out, err
}

var errCrossPartition = errors.New("batch items must belong to one partition")

func (f *Forwarder) batchPartition(keys []string, write bool) (uint32, routeMode, error) {
	var first uint32
	var mode routeMode
	view := f.Router.cur.Load()
	for i, k := range keys {
		p, _, target, err := view.owner(f.Router.region, k, write)
		if err != nil {
			return 0, mode, status.Error(codes.Unavailable, err.Error())
		}
		if i == 0 {
			first, mode = p, target
		} else if p != first || mode != target {
			return 0, mode, status.Error(codes.InvalidArgument, errCrossPartition.Error())
		}
	}
	return first, mode, nil
}

func (f *Forwarder) BatchGet(ctx context.Context, r *pb.BatchGetRequest) (*pb.BatchGetResponse, error) {
	if len(r.GetItems()) == 0 {
		return &pb.BatchGetResponse{}, nil
	}
	keys := make([]string, len(r.GetItems()))
	localOnly := false
	for i, it := range r.GetItems() {
		keys[i] = it.GetKey()
		localOnly = localOnly || it.GetHints().GetLocalOnly()
	}
	p, mode, err := f.batchPartition(keys, false)
	if err != nil {
		return nil, err
	}
	var out *pb.BatchGetResponse
	err = f.forward(ctx, p, mode, localOnly, "batch_get", func(ctx context.Context, c pb.CacheGatewayClient, _ Leader) (err error) {
		out, err = c.BatchGet(ctx, r)
		return err
	})
	return out, err
}

func (f *Forwarder) BatchPut(ctx context.Context, r *pb.BatchPutRequest) (*pb.BatchPutResponse, error) {
	if len(r.GetItems()) == 0 {
		if r != nil && r.IdempotencyKey != nil {
			return nil, status.Error(codes.InvalidArgument, "idempotent batch requires at least one item")
		}
		return &pb.BatchPutResponse{}, nil
	}
	keys := make([]string, len(r.GetItems()))
	for i, it := range r.GetItems() {
		keys[i] = it.GetKey()
	}
	p, mode, err := f.batchPartition(keys, true)
	if err != nil {
		return nil, err
	}
	var out *pb.BatchPutResponse
	err = f.forward(ctx, p, mode, false, "batch_put", func(ctx context.Context, c pb.CacheGatewayClient, node Leader) (err error) {
		out, err = c.BatchPut(ctx, r)
		if err == nil && r.GetIdempotencyKey() != "" {
			by := node.servedBy()
			for _, item := range out.Items {
				if item.ServedBy == nil {
					item.ServedBy = by
				}
			}
		}
		return err
	})
	return out, err
}
