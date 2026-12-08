package warmup

import (
	"context"
	"fmt"
	"strings"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSnapshotKeepsAllRecordsAndRejectsAnUndersizedStore(t *testing.T) {
	input := "{\"key\":\"a\",\"data\":\"YQ==\"}\n{\"key\":\"b\",\"data\":\"Yg==\"}\n"
	checkpoint, stats, err := Snapshot(t.Context(), strings.NewReader(input), store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	dst, err := store.New(store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := dst.Restore(checkpoint); err != nil {
		t.Fatal(err)
	}
	if stats.Rows != 2 || dst.Stats().Keys != 2 || string(dst.Peek("b", 0).Version.Data) != "b" {
		t.Fatalf("stats=%+v store=%+v", stats, dst.Stats())
	}

	cfg := store.Config{MaxValueBytes: 1, MaxBytes: 100}
	if checkpoint, _, err := Snapshot(t.Context(), strings.NewReader(input), cfg); err == nil || checkpoint != nil {
		t.Fatal("snapshot must not silently evict an input row")
	}
}

func TestBatchPutsHaveOnePartitionAndResumeAfterPartialAdmission(t *testing.T) {
	client := &warmupGateway{keys: make(map[string][]byte)}
	var input strings.Builder
	for i := range 12 {
		fmt.Fprintf(&input, "{\"key\":\"profile-%d\",\"data\":\"YQ==\"}\n", i)
	}
	stats, err := Batch(t.Context(), strings.NewReader(input.String()), client, BatchOptions{Partitions: 2, Rows: 3})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rows != 12 || len(client.keys) != 12 || stats.Retries != 1 || stats.Existing == 0 {
		t.Fatalf("stats=%+v keys=%d", stats, len(client.keys))
	}
}

type warmupGateway struct {
	keys       map[string][]byte
	refused    bool
	maxNewRows int
}

func (g *warmupGateway) BatchPut(_ context.Context, req *pb.BatchPutRequest, _ ...grpc.CallOption) (*pb.BatchPutResponse, error) {
	out := &pb.BatchPutResponse{}
	written := 0
	for _, item := range req.Items {
		if item.ExpectedRev == nil || *item.ExpectedRev != 0 || partition.Of(req.Items[0].Key, 2) != partition.Of(item.Key, 2) {
			return nil, status.Error(codes.InvalidArgument, "unexpected batch")
		}
		if _, ok := g.keys[item.Key]; ok {
			out.Items = append(out.Items, &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT, Rev: 1})
		} else {
			if g.maxNewRows > 0 && written == g.maxNewRows {
				return nil, status.Error(codes.ResourceExhausted, "outbox has only one free slot")
			}
			g.keys[item.Key] = item.Data
			written++
			out.Items = append(out.Items, &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1})
		}
		if !g.refused {
			g.refused = true
			return nil, status.Error(codes.ResourceExhausted, "outbox full after one write")
		}
	}
	return out, nil
}

func TestBatchSplitsWhenOutboxNeverFreesEnoughSlotsForAWholeBatch(t *testing.T) {
	client := &warmupGateway{keys: make(map[string][]byte), refused: true, maxNewRows: 1}
	var input strings.Builder
	const rows = 24
	inserted := 0
	for i := 0; inserted < rows; i++ {
		key := fmt.Sprintf("profile-%d", i)
		if partition.Of(key, 2) != 0 {
			continue
		}
		fmt.Fprintf(&input, "{\"key\":%q,\"data\":\"YQ==\"}\n", key)
		inserted++
	}
	stats, err := Batch(t.Context(), strings.NewReader(input.String()), client, BatchOptions{Partitions: 2, Rows: rows})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rows != rows || len(client.keys) != rows || stats.Existing == 0 {
		t.Fatalf("stats=%+v keys=%d", stats, len(client.keys))
	}
}

func (g *warmupGateway) BatchGet(_ context.Context, req *pb.BatchGetRequest, _ ...grpc.CallOption) (*pb.BatchGetResponse, error) {
	out := &pb.BatchGetResponse{}
	for _, item := range req.Items {
		data, ok := g.keys[item.Key]
		if !ok || (item.Rev != 0 && item.Rev != 1) {
			return nil, status.Error(codes.NotFound, "missing revision")
		}
		out.Items = append(out.Items, &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 1, LatestRev: 1, Data: data})
	}
	return out, nil
}
