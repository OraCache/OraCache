package warmup

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const maxBatchBytes = 1 << 20

// BatchClient is the master Gateway API used by the importer.
type BatchClient interface {
	BatchPut(context.Context, *pb.BatchPutRequest, ...grpc.CallOption) (*pb.BatchPutResponse, error)
	BatchGet(context.Context, *pb.BatchGetRequest, ...grpc.CallOption) (*pb.BatchGetResponse, error)
}

// BatchOptions matches the Gateway partition count and bounds writes per RPC.
type BatchOptions struct {
	Partitions uint32
	Rows       int
}

type batch struct {
	items []*pb.PutRequest
	lines []int64
	size  int
}

// Batch streams a dump to the master Gateway. Replaying a partially accepted
// batch only inserts missing keys and verifies conflicts by revision and value.
func Batch(ctx context.Context, in io.Reader, client BatchClient, opts BatchOptions) (Stats, error) {
	var stats Stats
	err := scanBatches(ctx, in, opts, func(b *batch) error { return b.send(ctx, client, &stats) })
	return stats, err
}

func scanBatches(ctx context.Context, in io.Reader, opts BatchOptions, send func(*batch) error) error {
	if opts.Partitions == 0 || opts.Partitions > partition.DefaultCount || opts.Rows < 1 || opts.Rows > 1000 {
		return fmt.Errorf("want 1..%d partitions and 1..1000 rows per batch", partition.DefaultCount)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	batches := make([]batch, opts.Partitions)
	sent := false
	flush := func(b *batch) error {
		if len(b.items) == 0 {
			return nil
		}
		if err := send(b); err != nil {
			return err
		}
		*b = batch{}
		sent = true
		return nil
	}
	err := scan(in, store.DefaultMaxValueBytes, func(line int64, row record) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := &batches[partition.Of(row.Key, opts.Partitions)]
		item := &pb.PutRequest{Key: row.Key, Data: row.Data, ExpectedRev: proto.Uint64(0)}
		size := proto.Size(item) + 6 // enclosing repeated message tag and length
		if b.size+size > maxBatchBytes || len(b.items) == opts.Rows {
			if err := flush(b); err != nil {
				return err
			}
		}
		b.items, b.lines = append(b.items, item), append(b.lines, line)
		b.size += size
		return nil
	})
	if err != nil {
		return err
	}
	for i := range batches {
		if err := flush(&batches[i]); err != nil {
			return err
		}
	}
	if !sent {
		return fmt.Errorf("dump contains no records")
	}
	return nil
}

func (b *batch) send(ctx context.Context, client BatchClient, stats *Stats) error {
	delay := 10 * time.Millisecond
	for attempt := 0; ; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		response, err := client.BatchPut(callCtx, &pb.BatchPutRequest{Items: b.items})
		cancel()
		if err == nil {
			return b.verify(ctx, client, response.GetItems(), stats)
		}
		code := status.Code(err)
		switch code {
		case codes.ResourceExhausted, codes.Unavailable, codes.DeadlineExceeded:
		default:
			return fmt.Errorf("BatchPut from line %d: %w", b.lines[0], err)
		}
		if code == codes.ResourceExhausted && attempt > 0 && len(b.items) > 1 {
			// A slow replica can free fewer outbox slots than a full batch
			// needs between attempts. Keep progress in smaller chunks.
			mid := len(b.items) / 2
			for _, part := range []batch{
				{items: b.items[:mid], lines: b.lines[:mid]},
				{items: b.items[mid:], lines: b.lines[mid:]},
			} {
				stats.Retries++
				if err := part.send(ctx, client, stats); err != nil {
					return err
				}
			}
			return nil
		}
		if attempt == 11 {
			return fmt.Errorf("BatchPut from line %d after retry budget: %w", b.lines[0], err)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		stats.Retries++
		delay = min(250*time.Millisecond, delay*2)
	}
}

func (b *batch) verify(ctx context.Context, client BatchClient, results []*pb.PutResponse, stats *Stats) error {
	if len(results) != len(b.items) {
		return fmt.Errorf("BatchPut from line %d: unexpected response length", b.lines[0])
	}
	var get pb.BatchGetRequest
	var indices []int
	for i, result := range results {
		switch result.GetStatus() {
		case pb.PutStatus_PUT_STATUS_OK:
		case pb.PutStatus_PUT_STATUS_CONFLICT:
			get.Items = append(get.Items, &pb.GetRequest{Key: b.items[i].Key, Rev: result.Rev})
			indices = append(indices, i)
		default:
			return fmt.Errorf("BatchPut line %d: %s", b.lines[i], result.GetStatus())
		}
	}
	if len(indices) != 0 {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		existing, err := client.BatchGet(callCtx, &get)
		cancel()
		if err != nil {
			return fmt.Errorf("verify conflicts from line %d: %w", b.lines[indices[0]], err)
		}
		if len(existing.GetItems()) != len(indices) {
			return fmt.Errorf("verify conflicts from line %d: unexpected response length", b.lines[indices[0]])
		}
		for j, item := range existing.GetItems() {
			i := indices[j]
			if item.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
				item.GetRev() != get.Items[j].Rev || item.GetLatestRev() != item.GetRev() ||
				!bytes.Equal(item.GetData(), b.items[i].Data) {
				return fmt.Errorf("line %d: existing key has a different or unavailable value", b.lines[i])
			}
		}
		stats.Existing += int64(len(indices))
	}
	for _, item := range b.items {
		stats.Rows++
		stats.PayloadBytes += int64(len(item.Data))
	}
	return nil
}
