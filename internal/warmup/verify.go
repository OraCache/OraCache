package warmup

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BatchGetClient provides the read operation needed to verify a regional warmup.
type BatchGetClient interface {
	BatchGet(context.Context, *pb.BatchGetRequest, ...grpc.CallOption) (*pb.BatchGetResponse, error)
}

// VerifyBatch streams a dump and checks the latest value of each key through a
// regional Gateway. The caller sets a deadline for waiting for replication.
func VerifyBatch(ctx context.Context, in io.Reader, client BatchGetClient, opts BatchOptions) error {
	// The import's byte budget also bounds the expected read response payload.
	if err := scanBatches(ctx, in, opts, func(b *batch) error { return b.verifyLatest(ctx, client) }); err != nil {
		return err
	}
	return ctx.Err()
}

func (b *batch) verifyLatest(ctx context.Context, client BatchGetClient) error {
	request := &pb.BatchGetRequest{Items: make([]*pb.GetRequest, 0, len(b.items))}
	for _, item := range b.items {
		request.Items = append(request.Items, &pb.GetRequest{Key: item.Key, Hints: &pb.RoutingHints{LocalOnly: true}})
	}
	backoff := 10 * time.Millisecond
	for ctx.Err() == nil {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		response, err := client.BatchGet(callCtx, request)
		cancel()
		if ctx.Err() != nil {
			break
		}
		if err == nil {
			complete, err := b.compareLatest(response.GetItems())
			if complete || err != nil {
				return err
			}
		} else {
			switch status.Code(err) {
			case codes.Unavailable, codes.DeadlineExceeded:
			default:
				return fmt.Errorf("verify batch from line %d: %w", b.lines[0], err)
			}
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		backoff = min(250*time.Millisecond, backoff*2)
	}
	return fmt.Errorf("waiting for regional data from line %d: %w", b.lines[0], ctx.Err())
}

func (b *batch) compareLatest(results []*pb.GetResponse) (bool, error) {
	if len(results) != len(b.items) {
		return false, fmt.Errorf("verify batch from line %d: unexpected response length", b.lines[0])
	}
	complete := true
	for i, result := range results {
		switch result.GetStatus() {
		case pb.GetStatus_GET_STATUS_MISS:
			complete = false
		case pb.GetStatus_GET_STATUS_HIT:
			if result.GetRev() == 0 || result.GetRev() != result.GetLatestRev() || !bytes.Equal(result.GetData(), b.items[i].Data) {
				return false, fmt.Errorf("line %d: latest value differs from the dump", b.lines[i])
			}
		default:
			return false, fmt.Errorf("read line %d: %s", b.lines[i], result.GetStatus())
		}
	}
	return complete, nil
}
