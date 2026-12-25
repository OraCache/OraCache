package replication

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

type testBucketSource struct {
	address  string
	mu       sync.Mutex
	queue    []uint64
	value    string
	ackCalls int
}

func TestBucketSenderUpdatesCPRoutesAndReleasesOldConnections(t *testing.T) {
	sender := NewBucketSender(&testBucketSource{}, slog.Default())
	defer sender.Close()
	if _, err := sender.clientsFor("b1", []string{"cp-old:1234"}); err != nil {
		t.Fatal(err)
	}
	old := sender.clients["cp-old:1234"].conn
	clients, err := sender.clientsFor("b1", []string{"cp-first:1234", "cp-second:1234", "cp-first:1234"})
	if err != nil || len(clients) != 2 || len(sender.clients) != 2 {
		t.Fatal(clients, err)
	}
	if old.GetState() != connectivity.Shutdown {
		t.Fatal("obsolete CP connection was not closed")
	}
	first := sender.clients["cp-first:1234"].conn
	if _, err := sender.clientsFor("b1", []string{"cp-second:1234", "cp-first:1234"}); err != nil {
		t.Fatal(err)
	}
	if sender.clients["cp-first:1234"].conn != first {
		t.Fatal("unchanged address must reuse connection")
	}
	if _, err := sender.clientsFor("b2", []string{"other:1234"}); err != nil {
		t.Fatal(err)
	}
	clients, err = sender.clientsFor("b1", nil)
	if err != nil || len(clients) != 0 || len(sender.clients) != 1 || sender.clients["other:1234"] == nil {
		t.Fatal("missing CP route must pause delivery", clients, err)
	}
	if first.GetState() != connectivity.Shutdown {
		t.Fatal("removed CP connection was not closed")
	}
	sender.Close()
	if _, err := sender.clientsFor("b1", nil); status.Code(err) != codes.Unavailable {
		t.Fatal("closed sender reopened connections", err)
	}
}

func (*testBucketSource) Status() shardraft.Status {
	return shardraft.Status{Running: true, Ready: true, Role: "StateLeader"}
}
func (*testBucketSource) Refresh() {}

func (s *testBucketSource) Next(_ context.Context, skip [partition.DefaultCount]byte) (*pb.ReplicateRequest, []string, func(context.Context) error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.queue) == 0 || skip[partition.Of("k", partition.DefaultCount)] != 0 {
		return nil, nil, nil, nil
	}
	id := s.queue[0]
	req := &pb.ReplicateRequest{Destination: &spb.Route{GroupId: "b1"},
		Batch: &spb.EventBatch{Events: []*spb.Event{{Sequence: id, Key: "k", Data: []byte(s.value)}}}}
	return req, []string{s.address}, func(context.Context) error { return s.ack(id) }, nil
}

func (s *testBucketSource) ack(id uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.queue) == 0 || s.queue[0] != id {
		return fmt.Errorf("wrong ACK %d", id)
	}
	s.queue = s.queue[1:]
	s.ackCalls++
	if s.ackCalls == 1 {
		return status.Error(codes.DeadlineExceeded, "ACK committed, response lost")
	}
	return nil
}

type lossyBucketReceiver struct {
	pb.UnimplementedReplicationServiceServer
	mu      sync.Mutex
	source  *testBucketSource
	applied uint64
	value   string
	calls   []uint64
}

func (r *lossyBucketReceiver) Replicate(_ context.Context, req *pb.ReplicateRequest) (*pb.ReplicateResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	event := req.Batch.Events[0]
	id := event.Sequence
	r.calls = append(r.calls, id)
	if id > r.applied+1 {
		return nil, status.Error(codes.FailedPrecondition, "gap")
	}
	if id == r.applied+1 {
		r.applied = id
		r.value = string(event.Data)
		if id == 1 {
			// Concurrent Put while the old key snapshot is being delivered.
			r.source.mu.Lock()
			r.source.queue = append(r.source.queue, 2)
			r.source.value = "new"
			r.source.mu.Unlock()
			return nil, status.Error(codes.Unavailable, "destination applied, response lost")
		}
	}
	return &pb.ReplicateResponse{AppliedId: r.applied}, nil
}

func TestBucketSenderSkipsMalformedVoterAddress(t *testing.T) {
	sender := NewBucketSender(&testBucketSource{}, slog.Default())
	defer sender.Close()
	for _, addresses := range [][]string{{"leader:1234", "bad%"}, {"bad%", "leader:1234"}} {
		clients, err := sender.clientsFor("b1", addresses)
		if err != nil || len(clients) != 1 || clients[0] != sender.clients["leader:1234"].client {
			t.Fatalf("lost healthy voter for %v: %v, %v", addresses, clients, err)
		}
	}
	clients, err := sender.clientsFor("b1", []string{"bad%"})
	if err != nil || len(clients) != 0 {
		t.Fatalf("unexpected clients for invalid route: %v, %v", clients, err)
	}
}

func TestBucketSenderLostDeliveryAndAckResponsesDoNotLoseConcurrentPut(t *testing.T) {
	source := &testBucketSource{queue: []uint64{1}, value: "old"}
	receiver := &lossyBucketReceiver{source: source}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterReplicationServiceServer(server, receiver)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	source.address = listener.Addr().String()
	sender := NewBucketSender(source, slog.Default())
	defer sender.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { sender.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		source.mu.Lock()
		empty := len(source.queue) == 0
		source.mu.Unlock()
		if empty {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("sender did not drain outbox")
		}
	}
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	if receiver.applied != 2 || receiver.value != "new" || len(receiver.calls) < 3 || receiver.calls[0] != 1 || receiver.calls[1] != 1 {
		t.Fatalf("lost update or no retry: applied=%d value=%s calls=%v", receiver.applied, receiver.value, receiver.calls)
	}
}

type bucketAttempt struct {
	key string
	seq uint64
}

type parallelBucketSource struct {
	testBucketSource
	acked   [3]uint64
	started chan bucketAttempt
	release [2]chan struct{}
}

func (s *parallelBucketSource) Next(_ context.Context, skip [partition.DefaultCount]byte) (*pb.ReplicateRequest, []string, func(context.Context) error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, key := range []string{"1187", "1329", "1450"} {
		if skip[partition.Of(key, partition.DefaultCount)] != 0 || s.acked[i] >= [...]uint64{2, 1, 1}[i] {
			continue
		}
		seq := s.acked[i] + 1
		req := &pb.ReplicateRequest{Batch: &spb.EventBatch{Events: []*spb.Event{{Key: key, Sequence: seq}}}}
		return req, []string{s.address}, func(ctx context.Context) error {
			select {
			case s.started <- bucketAttempt{key, seq}:
			case <-ctx.Done():
				return ctx.Err()
			}
			if i < len(s.release) && seq == 1 {
				select {
				case <-s.release[i]:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			s.acked[i] = seq
			return nil
		}, nil
	}
	return nil, nil, nil, nil
}

type echoBucketReceiver struct {
	pb.UnimplementedReplicationServiceServer
}

func (echoBucketReceiver) Replicate(_ context.Context, r *pb.ReplicateRequest) (*pb.ReplicateResponse, error) {
	return &pb.ReplicateResponse{AppliedId: r.Batch.Events[0].Sequence}, nil
}

func TestBucketSenderReservesSlotUntilAck(t *testing.T) {
	for _, limit := range []int{0, 2} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			pb.RegisterReplicationServiceServer(server, echoBucketReceiver{})
			go server.Serve(lis)
			defer server.Stop()
			src := &parallelBucketSource{started: make(chan bucketAttempt, 4), release: [2]chan struct{}{make(chan struct{}), make(chan struct{})}}
			src.address = lis.Addr().String()
			sender := NewBucketSender(src, nil)
			sender.Parallelism = limit
			defer sender.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			done := make(chan struct{})
			go func() { sender.Run(ctx); close(done) }()
			defer func() { cancel(); <-done }()
			next := func() bucketAttempt {
				t.Helper()
				select {
				case got := <-src.started:
					return got
				case <-ctx.Done():
					t.Fatal("delivery stalled", ctx.Err())
					return bucketAttempt{}
				}
			}
			expect := func(key string, seq uint64) {
				t.Helper()
				if got := next(); got != (bucketAttempt{key, seq}) {
					t.Fatalf("got %v, want %s/%d", got, key, seq)
				}
			}
			if limit == 0 {
				expect("1187", 1)
			} else {
				a, b := next(), next()
				if a.key == b.key || a.seq != 1 || b.seq != 1 || (a.key != "1187" && b.key != "1187") || (a.key != "1329" && b.key != "1329") {
					t.Fatalf("expected the first two buckets in flight, got %v and %v", a, b)
				}
			}
			select {
			case got := <-src.started:
				t.Fatalf("slot freed before ACK: %v", got)
			case <-time.After(150 * time.Millisecond):
			}
			close(src.release[1])
			if limit > 1 {
				expect("1450", 1) // Another bucket advances while the first ACK for A is still blocked.
			}
			close(src.release[0])
			expect("1187", 2)
			if limit == 0 {
				expect("1329", 1)
				expect("1450", 1)
			}
		})
	}
}
