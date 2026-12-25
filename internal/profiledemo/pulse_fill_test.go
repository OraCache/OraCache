package profiledemo

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

type missFlightRepo struct {
	fakeRepo
	mu     sync.Mutex
	calls  map[int]int
	readFn func(context.Context, int, int) ([]byte, error)
}

func (r *missFlightRepo) read(ctx context.Context, id int, v view) ([]byte, error) {
	r.mu.Lock()
	r.calls[id]++
	call := r.calls[id]
	r.mu.Unlock()
	return r.readFn(ctx, id, call)
}

type missFlightCache struct {
	mu     sync.Mutex
	values map[string][]byte
	misses chan string
	puts   int
}

func (c *missFlightCache) Get(ctx context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	data, ok := c.values[r.Key]
	c.mu.Unlock()
	if ok {
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Data: data}, nil
	}
	c.misses <- r.Key
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
}
func (c *missFlightCache) Put(ctx context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.puts++
	if _, ok := c.values[r.Key]; ok {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT}, nil
	}
	c.values[r.Key] = r.Data
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil
}
func (c *missFlightCache) Delete(ctx context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.values, r.Key)
	return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_DELETED}, nil
}

type missFlightResult struct {
	source string
	counts pulseCounts
	err    error
}

func readFlight(s *service, ctx context.Context, id int) <-chan missFlightResult {
	done := make(chan missFlightResult, 1)
	go func() {
		var m pulseCounts
		_, source, _, err := s.read(context.WithValue(ctx, pulseKey{}, &m), id, "cache", "test", basicView)
		done <- missFlightResult{source, m, err}
	}()
	return done
}

func waitFlight[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("fixture timed out")
	}
	var zero T
	return zero
}

func TestPulseMissFlightCoalescesOnlyExactKeyAndReclaims(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	cache := &missFlightCache{values: map[string][]byte{}, misses: make(chan string, 32)}
	repo := &missFlightRepo{calls: map[int]int{}, readFn: func(ctx context.Context, id, call int) ([]byte, error) {
		if id == 2 && call == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []byte(fmt.Sprintf(`{"id":%d}`, id)), nil
	}}
	s := &service{repo: repo, cache: cache}
	leader := readFlight(s, ctx, 2)
	waitFlight(t, entered)
	// First GET and recheck from the leader.
	waitFlight(t, cache.misses)
	waitFlight(t, cache.misses)
	followers := make([]<-chan missFlightResult, 7)
	for i := range followers {
		followers[i] = readFlight(s, ctx, 2)
		waitFlight(t, cache.misses)
	}
	// ID 258 shares the old outer stripe with ID 2, but independent fill keys
	// must not block each other (the shared read lock permits both readers).
	other := waitFlight(t, readFlight(s, ctx, 258))
	if other.err != nil || other.source != "miss" || other.counts.Select != 1 || other.counts.Get != 2 {
		t.Fatalf("unrelated key blocked: %+v", other)
	}
	close(release)
	got := waitFlight(t, leader)
	if got.err != nil || got.source != "miss" || got.counts.Select != 1 || got.counts.Fill != 1 || got.counts.Get != 2 {
		t.Fatalf("owner: %+v", got)
	}
	for _, ch := range followers {
		got = waitFlight(t, ch)
		if got.err != nil || got.source != "hit" || got.counts.Select != 0 || got.counts.Fill != 0 || got.counts.Get != 2 {
			t.Fatalf("waiter did not report actual cache hit: %+v", got)
		}
	}
	if repo.calls[2] != 1 || repo.calls[258] != 1 || cache.puts != 2 || len(s.pulse.fills.active) != 0 {
		t.Fatalf("unexpected calls=%v PUTs=%d entries=%d", repo.calls, cache.puts, len(s.pulse.fills.active))
	}
}

func TestPulseMissFlightWaiterAndOwnerCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	entered := make(chan struct{})
	cache := &missFlightCache{values: map[string][]byte{}, misses: make(chan string, 16)}
	repo := &missFlightRepo{calls: map[int]int{}, readFn: func(ctx context.Context, id, call int) ([]byte, error) {
		if call == 1 {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return []byte(fmt.Sprintf(`{"id":%d}`, id)), nil
	}}
	s := &service{repo: repo, cache: cache}
	ownerCtx, cancelOwner := context.WithCancel(ctx)
	defer cancelOwner()
	owner := readFlight(s, ownerCtx, 2)
	waitFlight(t, entered)
	waitFlight(t, cache.misses)
	waitFlight(t, cache.misses)
	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	waiter := readFlight(s, waitCtx, 2)
	waitFlight(t, cache.misses)
	cancelWait()
	got := waitFlight(t, waiter)
	if got.err != context.Canceled || got.counts.Select != 0 || got.counts.Fill != 0 {
		t.Fatalf("cancelled waiter ran DB/PUT: %+v", got)
	}
	follower := readFlight(s, ctx, 2)
	waitFlight(t, cache.misses)
	cancelOwner()
	got = waitFlight(t, owner)
	if got.err != context.Canceled || got.counts.SelectAttempts != 1 || got.counts.Fill != 0 {
		t.Fatalf("cancelled owner: %+v", got)
	}
	got = waitFlight(t, follower)
	if got.err != nil || got.source != "miss" || got.counts.Select != 1 || got.counts.Fill != 1 {
		t.Fatalf("cancelled owner poisoned next request: %+v", got)
	}
	if repo.calls[2] != 2 || cache.puts != 1 || len(s.pulse.fills.active) != 0 {
		t.Fatalf("flight leaked or duplicated: calls=%v PUT=%d active=%d", repo.calls, cache.puts, len(s.pulse.fills.active))
	}
}
