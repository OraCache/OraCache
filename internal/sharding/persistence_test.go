package sharding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type testState struct {
	mu       sync.Mutex
	raw      []byte
	revision int64
}

func (s *testState) LoadShards(context.Context) ([]byte, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.raw, s.revision, nil
}

func (s *testState) SaveShards(_ context.Context, prev int64, data []byte) ([]byte, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev == s.revision {
		s.raw = data
		s.revision++
	}
	return s.raw, s.revision, nil
}

// Interrupt the first owner change for bucket 3 after both groups have
// accepted the sealed data. Simulate both possible outcomes of a lost reply.
type interruptedSave struct {
	*testState
	committed   bool
	retryError  codes.Code
	interrupted chan struct{}
	prev        int64
	data        []byte
}

func (s *interruptedSave) SaveShards(ctx context.Context, prev int64, data []byte) ([]byte, int64, error) {
	// A refused retry cannot invalidate the earlier successful CAS.
	if s.retryError != codes.OK && s.data != nil && prev == s.prev {
		return nil, 0, status.Error(s.retryError, "retry refused")
	}
	if s.data == nil {
		var state snapshot
		if err := json.Unmarshal(data, &state); err != nil {
			return nil, 0, err
		}
		if state.Topology.Current["a"].Buckets[3].Epoch == 2 {
			s.data, s.prev = data, prev
			if s.committed {
				s.testState.SaveShards(ctx, prev, data)
			}
			close(s.interrupted)
			<-ctx.Done()
			return nil, 0, ctx.Err()
		}
	}
	return s.testState.SaveShards(ctx, prev, data)
}

func persistentController(t *testing.T, base *Cluster, store Persistence) *Cluster {
	t.Helper()
	cfg := base.cfg
	cfg.Persistence = store
	c, err := NewController(t.Context(), cfg, base.groups)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestDurableCutover(t *testing.T) {
	for _, tc := range []struct {
		name               string
		restart, committed bool
		retryError         codes.Code
	}{
		{"restart_before_commit", true, false, codes.OK},
		{"restart_after_commit", true, true, codes.OK},
		{"timeout_before_commit", false, false, codes.OK},
		{"timeout_after_commit", false, true, codes.PermissionDenied},
		{"committed_while_writes_fail", false, true, codes.ResourceExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			if tc.restart {
				cfg.CutoverTimeout = 3 * time.Second
			}
			base := testCluster(t, cfg)
			s := &interruptedSave{testState: &testState{revision: 1}, committed: tc.committed,
				retryError: tc.retryError, interrupted: make(chan struct{})}
			c := persistentController(t, base, s)
			key := keyIn(3)
			rev := put(t, c.client("a"), key, "before", nil)
			eventually(t, func() bool {
				v, err := c.client("b").Get(t.Context(), &pb.GetRequest{Key: key})
				return err == nil && v.Rev == rev
			})
			id := addShard(t, c, "2")
			select {
			case <-s.interrupted:
			case <-time.After(5 * time.Second):
				t.Fatal("cutover not reached")
			}
			if tc.restart {
				c.Close()
				c = persistentController(t, base, s.testState)
			}
			op := waitDone(t, c, id)
			if (op.Regions["a"].Retries > 0) == tc.committed {
				t.Fatalf("unexpected retries: %v", op)
			}
			// A delayed CAS must never undo a recovery decision.
			before, revision, _ := s.LoadShards(t.Context())
			_, got, _ := s.testState.SaveShards(t.Context(), s.prev, s.data)
			if got != revision || len(before) == 0 {
				t.Fatal("accepted late commit")
			}
			for _, region := range []string{"a", "b"} {
				v, err := c.client(region).Get(t.Context(), &pb.GetRequest{Key: key})
				if err != nil || v.Rev != rev || string(v.Data) != "before" || v.ServedBy.Instance != region+"2" {
					t.Fatalf("read moved value in %s: %v, %v", region, v, err)
				}
			}
		})
	}
}

func TestDurableRemovalAndWriterFencing(t *testing.T) {
	base := testCluster(t, testConfig())
	store := &testState{revision: 1}
	first := persistentController(t, base, store)
	added := waitDone(t, first, addShard(t, first, "2"))
	second := persistentController(t, base, store)
	if _, err := first.RemoveShard(t.Context(), &spb.RemoveShardRequest{ShardId: "2"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("superseded CP could change ownership: %v", err)
	}
	removed, err := second.RemoveShard(t.Context(), &spb.RemoveShardRequest{ShardId: "2"})
	if err != nil {
		t.Fatal(err)
	}
	done := waitDone(t, second, removed.Id)
	third := persistentController(t, base, store)
	if _, err := second.GetConfig(t.Context(), nil); status.Code(err) != codes.Unavailable {
		t.Fatalf("superseded CP served a stale map: %v", err)
	}
	if !proto.Equal(second.topology.Load(), third.topology.Load()) ||
		!proto.Equal(progress(t, third, added.Id), added) || !proto.Equal(progress(t, third, done.Id), done) {
		t.Fatal("map or operation history changed on restart")
	}
	if _, err := third.AddShard(t.Context(), &spb.AddShardRequest{ShardId: "2", RaftGroupIdsByRegion: base.cfg.Groups["2"]}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("removed shard ID reused: %v", err)
	}
	waitDone(t, third, addShard(t, third, "3"))
}

// Hold the reservation of B's next transfer while A is already sealed.
// Reads remain available throughout the write failure.
type deniedBegin struct {
	*testState
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *deniedBegin) SaveShards(ctx context.Context, prev int64, data []byte) ([]byte, int64, error) {
	var state snapshot
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, 0, err
	}
	if tr := state.Transfers["b"]; tr != nil && tr.Bucket == 1 {
		s.once.Do(func() { close(s.entered) })
		select {
		case <-s.release:
			return nil, 0, status.Error(codes.PermissionDenied, "reservation refused")
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return s.testState.SaveShards(ctx, prev, data)
}

func TestSealedRegionCanAbortWhileAnotherRegionSaves(t *testing.T) {
	cfg := testConfig()
	cfg.CutoverTimeout = 500 * time.Millisecond
	base := testCluster(t, cfg)
	db := &deniedBegin{testState: &testState{revision: 1}, entered: make(chan struct{}), release: make(chan struct{})}
	startB := make(chan struct{})
	base.groups["b2"] = &heldImport{Group: base.groups["b2"], release: startB}
	base.groups["a2"] = &heldImport{Group: base.groups["a2"], bucket: 1, sealed: true, release: db.entered}
	c := persistentController(t, base, db)
	id := addShard(t, c, "2")
	eventually(t, func() bool {
		p := progress(t, c, id).Regions["a"]
		return p.Bucket == 1 && p.Phase == "SEALED"
	})
	close(startB)
	select {
	case <-db.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("B did not reach reservation")
	}
	// No decision for A has been sent to etcd. Its deadline must still
	// trigger RESUME, and the status handler must not wait for B either.
	key := keyIn(1)
	result := make(chan error, 1)
	go func() {
		_, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
		result <- err
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("status read waited for the other region's write")
	}
	eventually(t, func() bool {
		_, err := c.client("a").Get(t.Context(), &pb.GetRequest{Key: key})
		return err == nil
	})
	if owner := c.topology.Load().Current["a"].Buckets[1]; owner.GroupId != "a0" {
		t.Fatalf("unexpected owner after timeout: %v", owner)
	}
	close(db.release)
	eventually(t, func() bool {
		op, err := c.GetOperation(t.Context(), &spb.GetOperationRequest{OperationId: id})
		return err == nil && op.Status == "BLOCKED" && op.Regions["b"].Reason != ""
	})
}

type lostClaim struct {
	*testState
	committed bool
}

func (s lostClaim) SaveShards(ctx context.Context, prev int64, data []byte) ([]byte, int64, error) {
	if s.committed {
		s.testState.SaveShards(ctx, prev, data)
	}
	return nil, 0, context.DeadlineExceeded
}

func TestVerifyLostClaimBeforeServing(t *testing.T) {
	base := testCluster(t, testConfig())
	s := &testState{revision: 1}
	old := persistentController(t, base, s)
	cfg := base.cfg
	cfg.Persistence = lostClaim{testState: s}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if c, err := NewController(ctx, cfg, base.groups); err == nil {
		c.Close()
		t.Fatal("started without a confirmed claim")
	}
	if _, err := old.GetConfig(t.Context(), nil); err != nil {
		t.Fatalf("old coordinator lost an uncommitted claim: %v", err)
	}
	next := persistentController(t, base, lostClaim{testState: s, committed: true})
	if _, err := next.GetConfig(t.Context(), nil); err != nil {
		t.Fatalf("new coordinator failed to verify its claim: %v", err)
	}
	if _, err := old.GetConfig(t.Context(), nil); status.Code(err) != codes.Unavailable {
		t.Fatalf("old coordinator still serving: %v", err)
	}
}

// The first request can reach the store after the verification read.
type delayedClaim struct {
	*testState
	prev      int64
	data      []byte
	onTimeout func()
}

func (s *delayedClaim) SaveShards(ctx context.Context, prev int64, data []byte) ([]byte, int64, error) {
	if s.data == nil {
		s.prev, s.data = prev, data
		if s.onTimeout != nil {
			s.onTimeout()
		}
		return nil, 0, context.DeadlineExceeded
	}
	return s.testState.SaveShards(ctx, prev, data)
}

func TestDelayedClaimCannotReplaceServingCoordinator(t *testing.T) {
	base := testCluster(t, testConfig())
	store := &testState{revision: 1}
	old := persistentController(t, base, store)
	s := &delayedClaim{testState: store}
	next := persistentController(t, base, s)
	if _, rev, _ := store.LoadShards(t.Context()); rev != s.prev+1 {
		t.Fatal("started before the retry was confirmed")
	}
	got, rev, err := store.SaveShards(t.Context(), s.prev, s.data)
	if err != nil || rev != s.prev+1 || !bytes.Equal(got, s.data) {
		t.Fatalf("claim was not retried at the original revision: %d -> %d, %v", s.prev, rev, err)
	}
	if _, err := next.GetConfig(t.Context(), nil); err != nil {
		t.Fatalf("late claim superseded the serving coordinator: %v", err)
	}
	if _, err := old.GetConfig(t.Context(), nil); status.Code(err) != codes.Unavailable {
		t.Fatalf("old coordinator still serving: %v", err)
	}
}

func TestClaimCannotOverwriteConcurrentPlan(t *testing.T) {
	base := testCluster(t, testConfig())
	store := &testState{revision: 1}
	old := persistentController(t, base, store)
	var id string
	s := &delayedClaim{testState: store, onTimeout: func() {
		id = addShard(t, old, "2")
	}}
	cfg := base.cfg
	cfg.Persistence = s
	if c, err := NewController(t.Context(), cfg, base.groups); err == nil {
		c.Close()
		t.Fatal("takeover overwrote a newly admitted plan")
	} else if !errors.Is(err, lostWriter) {
		t.Fatal(err)
	}
	// Deliver the first claim late. The original controller must still
	// finish its plan under the same operation ID.
	store.SaveShards(t.Context(), s.prev, s.data)
	waitDone(t, old, id)
}

func TestDynamicAdmissionLostReply(t *testing.T) {
	base := testCluster(t, testConfig())
	for _, committed := range []bool{false, true} {
		db := &testState{revision: 1}
		cfg := base.cfg
		cfg.Persistence = db
		cfg.Groups = map[string]map[string]string{"0": base.cfg.Groups["0"]}
		baseline := map[string]Group{"a0": base.groups["a0"], "b0": base.groups["b0"]}
		c, err := NewController(t.Context(), cfg, baseline)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		ctx, cancel := context.WithCancel(t.Context())
		req := &spb.AddShardRequest{ShardId: "2", RaftGroupIdsByRegion: base.cfg.Groups["2"]}
		var delayed []byte
		var revision int64
		admit := func(ctx context.Context, prev int64, data []byte) ([]byte, int64, error) {
			revision, delayed = prev, data
			if committed {
				db.SaveShards(ctx, prev, data)
			}
			cancel()
			return nil, 0, context.Canceled
		}
		op, err := c.AddWithGroups(ctx, req, base.groups, func() (PublishShard, error) { return admit, nil })
		cancel()
		if !committed {
			if status.Code(err) != codes.Canceled || c.cfg.Groups["2"] != nil || c.groups["a2"] != nil {
				t.Fatalf("rolled-back groups survived cancellation: %v, %v", op, err)
			}
			if got, rev, _ := db.SaveShards(t.Context(), revision, delayed); rev == revision || bytes.Equal(got, delayed) {
				t.Fatal("late registration overwrote the rollback")
			}
			c.Close()
			recovered, err := NewController(t.Context(), cfg, baseline)
			if err != nil {
				t.Fatal(err)
			}
			recovered.Close()
			continue
		}
		if err != nil || op.Id != "op-1" {
			t.Fatalf("lost confirmed admission: %v, %v", op, err)
		}
		waitDone(t, c, op.Id)
		c.Close()
		cfg.Groups = map[string]map[string]string{"0": base.cfg.Groups["0"], "2": base.cfg.Groups["2"]}
		recovered, err := NewController(t.Context(), cfg, base.groups)
		if err != nil {
			t.Fatal(err)
		}
		defer recovered.Close()
		if !proto.Equal(recovered.topology.Load(), c.topology.Load()) {
			t.Fatal("recovered a different map")
		}
	}
}

func TestMissingOrInvalidSnapshotDoesNotBootstrap(t *testing.T) {
	base := testCluster(t, testConfig())
	for _, s := range []*testState{{}, {raw: []byte("{}"), revision: 1}} {
		cfg := base.cfg
		cfg.Persistence = s
		before := s.revision
		if c, err := NewController(t.Context(), cfg, base.groups); err == nil {
			c.Close()
			t.Fatal("missing or invalid snapshot accepted")
		}
		if s.revision != before {
			t.Fatal("overwrote invalid snapshot")
		}
	}
}
