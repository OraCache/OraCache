// Package sdk implements bounded, idempotent OraCache mutations over gRPC.
package sdk

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	randv2 "math/rand/v2"
	"time"
	"unicode/utf8"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Options controls the retry budget. Zero fields select the defaults.
type Options struct {
	MaxAttempts    int           // default: 3, range: 1..10
	AttemptTimeout time.Duration // default: 1.5 seconds
	TotalTimeout   time.Duration // default: 5 seconds, maximum: 4 minutes
}

// Client sends protected writes through a caller-owned Gateway client.
type Client struct {
	gateway pb.CacheGatewayClient
	options Options
}

// New validates options for a client that callers may reuse concurrently.
func New(gateway pb.CacheGatewayClient, options Options) (*Client, error) {
	if options.MaxAttempts == 0 {
		options.MaxAttempts = 3
	}
	if options.AttemptTimeout == 0 {
		options.AttemptTimeout = 1500 * time.Millisecond
	}
	if options.TotalTimeout == 0 {
		options.TotalTimeout = 5 * time.Second
	}
	if gateway == nil || options.MaxAttempts < 1 || options.MaxAttempts > 10 || options.AttemptTimeout < 0 ||
		options.TotalTimeout < 0 || options.TotalTimeout > 4*time.Minute {
		return nil, fmt.Errorf("sdk: invalid Gateway client or retry budget")
	}
	return &Client{gateway: gateway, options: options}, nil
}

// NewIdempotencyKey creates a random ID that an application can persist
// together with the original mutation before its first network attempt.
func NewIdempotencyKey() (string, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", fmt.Errorf("sdk: generate idempotency key: %w", err)
	}
	return hex.EncodeToString(random[:]), nil
}

// OutcomeUnknownError means an attempt may have committed. Key identifies
// the original mutation for recovery within the same Raft Group and window.
type OutcomeUnknownError struct {
	Key   string
	Cause error
}

func (e *OutcomeUnknownError) Error() string {
	return fmt.Sprintf("sdk: mutation outcome unknown: %v", e.Cause)
}
func (e *OutcomeUnknownError) Unwrap() error { return e.Cause }

// IncompatibleError reports that protected writes are unavailable at this
// endpoint. Key records the original ID, including an automatically generated one.
type IncompatibleError struct {
	Key   string
	Cause error
}

func (e *IncompatibleError) Error() string {
	return fmt.Sprintf("sdk: endpoint does not support protected writes: %v", e.Cause)
}
func (e *IncompatibleError) Unwrap() error { return e.Cause }

// Put sends a protected Put. If neither key nor the request supplies an ID, Put generates one.
func (c *Client) Put(ctx context.Context, req *pb.PutRequest, key string) (*pb.PutResponse, error) {
	wire := proto.CloneOf(req)
	if wire == nil {
		return nil, status.Error(codes.InvalidArgument, "missing Put request")
	}
	return retry(ctx, c.options, key, wire.IdempotencyKey, func(ctx context.Context, id string) (*pb.PutResponse, error) {
		wire.IdempotencyKey = &id
		return c.gateway.Put(ctx, wire, grpc.MaxRetryRPCBufferSize(0))
	})
}

// Delete sends a protected Delete. If neither key nor the request supplies an ID, Delete generates one.
func (c *Client) Delete(ctx context.Context, req *pb.DeleteRequest, key string) (*pb.DeleteResponse, error) {
	wire := proto.CloneOf(req)
	if wire == nil {
		return nil, status.Error(codes.InvalidArgument, "missing Delete request")
	}
	return retry(ctx, c.options, key, wire.IdempotencyKey, func(ctx context.Context, id string) (*pb.DeleteResponse, error) {
		wire.IdempotencyKey = &id
		return c.gateway.Delete(ctx, wire, grpc.MaxRetryRPCBufferSize(0))
	})
}

// BatchPut sends a protected Partition-local batch with one ID for all items.
func (c *Client) BatchPut(ctx context.Context, req *pb.BatchPutRequest, key string) (*pb.BatchPutResponse, error) {
	wire := proto.CloneOf(req)
	if wire == nil {
		return nil, status.Error(codes.InvalidArgument, "missing BatchPut request")
	}
	return retry(ctx, c.options, key, wire.IdempotencyKey, func(ctx context.Context, id string) (*pb.BatchPutResponse, error) {
		wire.IdempotencyKey = &id
		return c.gateway.BatchPut(ctx, wire, grpc.MaxRetryRPCBufferSize(0))
	})
}

func retry[T any](ctx context.Context, options Options, key string, requestKey *string, call func(context.Context, string) (T, error)) (T, error) {
	var zero T
	var err error
	if requestKey != nil {
		if *requestKey == "" || (key != "" && key != *requestKey) {
			return zero, status.Error(codes.InvalidArgument, "request idempotency key is empty or differs from the SDK argument")
		}
		key = *requestKey
	}
	if key == "" {
		key, err = NewIdempotencyKey()
		if err != nil {
			return zero, err
		}
	}
	if len(key) > 128 || !utf8.ValidString(key) {
		return zero, status.Error(codes.InvalidArgument, "idempotency key must contain 1..128 UTF-8 bytes")
	}
	ctx, cancel := context.WithTimeout(ctx, options.TotalTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	var uncertain bool
	var code codes.Code
	backoff := 50 * time.Millisecond
	for attempt := 0; attempt < options.MaxAttempts && ctx.Err() == nil; attempt++ {
		left := options.MaxAttempts - attempt
		perAttempt := min(options.AttemptTimeout, time.Until(deadline)/time.Duration(left))
		attemptCtx, stop := context.WithTimeout(ctx, perAttempt)
		out, failure := call(attemptCtx, key)
		stop()
		if failure == nil {
			return out, nil
		}
		err = failure
		rpcStatus, recognized := status.FromError(failure)
		if !recognized {
			rpcStatus = status.FromContextError(failure)
		}
		code = rpcStatus.Code()
		switch code {
		case codes.Unimplemented:
			err = &IncompatibleError{Key: key, Cause: failure}
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Unknown, codes.Internal, codes.DataLoss:
			uncertain = true
		}
		if (code != codes.Unavailable && code != codes.DeadlineExceeded) || left == 1 || ctx.Err() != nil {
			break
		}
		maxWait := min(backoff, time.Until(deadline)/2)
		if maxWait <= 0 {
			break
		}
		timer := time.NewTimer(randv2.N(maxWait))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
		backoff = min(backoff*2, 400*time.Millisecond)
	}
	if ctx.Err() != nil && (err == nil || code == codes.Unavailable || code == codes.DeadlineExceeded || code == codes.Canceled) {
		err = status.FromContextError(ctx.Err()).Err()
	}
	if uncertain {
		return zero, &OutcomeUnknownError{Key: key, Cause: err}
	}
	return zero, err
}
