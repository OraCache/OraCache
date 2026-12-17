//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/docker/docker/client"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const replicationTestTTL = 15 * time.Second

// Share one isolated Compose project across the replication scenarios
func TestRegionReplication(t *testing.T) {
	stack := newReplicationStack(t)
	t.Run("VersionsAndDeletion", func(t *testing.T) {
		s := *stack
		s.t = t
		first := s.put("versions", []byte("first\x00\xff"))
		second := s.put("versions", []byte("second"))
		for _, replica := range [][]pb.CacheGatewayClient{s.b, s.c} {
			s.waitVersion(replica, "versions", first, []byte("first\x00\xff"), second)
			s.waitVersion(replica, "versions", second, []byte("second"), second)
		}
		s.delete("versions")
		s.waitMissing(s.b, "versions")
		s.waitMissing(s.c, "versions")
	})

	t.Run("AfterSlavePause", func(t *testing.T) {
		s := *stack
		s.t = t
		seed := s.put("delete-while-paused", []byte("present in B"))
		s.waitVersion(s.b, "delete-while-paused", seed, []byte("present in B"), seed)
		s.waitVersion(s.c, "delete-while-paused", seed, []byte("present in B"), seed)

		resume := s.pauseSlave()
		first := s.put("written-while-paused", []byte("first"))
		second := s.put("written-while-paused", []byte("second"))
		s.delete("delete-while-paused")
		s.waitVersion(s.c, "written-while-paused", first, []byte("first"), second)
		s.waitVersion(s.c, "written-while-paused", second, []byte("second"), second)
		s.waitMissing(s.c, "delete-while-paused")
		resume()

		s.waitVersion(s.b, "written-while-paused", first, []byte("first"), second)
		s.waitVersion(s.b, "written-while-paused", second, []byte("second"), second)
		s.waitMissing(s.b, "delete-while-paused")
	})

	t.Run("AfterOutboxOverflow", func(t *testing.T) {
		s := *stack
		s.t = t
		var last struct {
			key  string
			data []byte
			rev  uint64
		}
		exerciseOutboxOverflow(8, outboxOverflowCase{
			put: s.put,
			seed: func(rev uint64, data []byte) {
				s.waitVersion(s.b, overflowObsolete, rev, data, rev)
				s.waitRead(s.bGateway, &pb.GetRequest{Key: overflowObsolete}, func(r *pb.GetResponse) bool {
					return r.GetRev() == rev && r.GetServedBy().GetRegion() == "region-b"
				})
			},
			pause: s.pauseSlave, remove: s.delete,
			ackWhilePaused: func(n int, key string, rev uint64, data []byte) {
				last.key, last.rev, last.data = key, rev, data
				s.waitRead(s.c, &pb.GetRequest{Key: key}, func(r *pb.GetResponse) bool {
					return r.GetRev() == rev && r.GetServedBy().GetRegion() == "region-c"
				})
				if n == 2 {
					s.waitOverflowFailover()
				}
			},
			overflowed: s.waitOverflowFailover,
			postResume: func() {
				s.waitRead(s.bGateway, &pb.GetRequest{Key: overflowObsolete}, func(r *pb.GetResponse) bool {
					return r.GetStatus() == pb.GetStatus_GET_STATUS_MISS && r.GetServedBy().GetRegion() == "region-b"
				})
				s.waitVersion(s.bGateway, last.key, last.rev, last.data, last.rev)
			},
		})
	})

	t.Run("EvictionReplication", func(t *testing.T) {
		s := *stack
		s.t = t

		const oldKey = "e2e:eviction:old"
		const nextKey = "e2e:eviction:next"

		data := bytes.Repeat([]byte("x"), 10*1024)
		written := time.Now()

		oldRev := s.put(oldKey, data)
		oldLatest := s.put(oldKey, data)
		s.waitVersion(s.b, oldKey, oldRev, data, oldLatest)
		s.waitVersion(s.b, oldKey, oldLatest, data, oldLatest)

		nextRev := s.put(nextKey, data)
		nextLatest := s.put(nextKey, data)
		s.waitVersion(s.b, nextKey, nextRev, data, nextLatest)
		s.waitVersion(s.b, nextKey, nextLatest, data, nextLatest)

		s.waitRead(s.a, &pb.GetRequest{Key: oldKey}, func(r *pb.GetResponse) bool {
			return r.Status == pb.GetStatus_GET_STATUS_MISS
		})
		s.waitMissing(s.b, oldKey)

		if time.Since(written) >= replicationTestTTL {
			t.Fatal("eviction verification took too long to distinguish it from TTL")
		}

		s.delete(nextKey)
		s.waitMissing(s.b, nextKey)
	})

	t.Run("TTL", func(t *testing.T) {
		s := *stack
		s.t = t
		const hotKey = "e2e:ttl:a"
		oldData := bytes.Repeat([]byte("a"), 10*1024)
		newData := bytes.Repeat([]byte("b"), 10*1024)
		oldRev := s.put(hotKey, oldData)
		newRev := s.put(hotKey, newData)
		s.waitVersion(s.b, hotKey, oldRev, oldData, newRev)
		s.waitVersion(s.b, hotKey, newRev, newData, newRev)
		slave := s.waitRead(
			s.b,
			&pb.GetRequest{Key: "ttl-test-readiness"},
			func(r *pb.GetResponse) bool {
				return r.Status == pb.GetStatus_GET_STATUS_MISS
			},
		)

		keepHot := func(duration time.Duration) {
			t.Helper()
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()

			until := time.Now().Add(duration)
			for time.Now().Before(until) {
				ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
				res, err := slave.Get(ctx, &pb.GetRequest{
					Key: hotKey,
					Rev: oldRev,
				})
				cancel()

				if err != nil ||
					res.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
					res.GetRev() != oldRev ||
					res.GetLatestRev() != newRev ||
					!bytes.Equal(res.GetData(), oldData) {
					t.Fatalf("read old version from slave: %v, %v", res, err)
				}

				select {
				case <-ticker.C:
				case <-s.ctx.Done():
					t.Fatal(s.ctx.Err())
				}
			}
		}
		keepHot(2 * time.Second)
		leader := s.sourceLeader()
		killed := false
		for i, candidate := range s.a {
			if candidate != leader {
				continue
			}

			service := fmt.Sprintf("a-%d", i+1)
			containerID := s.containerID(service)

			ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			err := s.docker.ContainerKill(ctx, containerID, "SIGKILL")
			cancel()
			if err != nil {
				t.Fatalf("kill master leader %s: %v", service, err)
			}
			t.Logf("killed master leader %s", service)
			killed = true
			break
		}
		if !killed {
			t.Fatal("could not identify master leader")
		}
		keepHot(2 * replicationTestTTL)
		s.waitVersion(s.b, hotKey, newRev, newData, newRev)
		for attempt := 0; attempt < 3; attempt++ {
			timer := time.NewTimer(replicationTestTTL + 2*time.Second)
			select {
			case <-timer.C:
			case <-s.ctx.Done():
				timer.Stop()
				t.Fatal(s.ctx.Err())
			}

			allMissing := true
			for _, clients := range [][]pb.CacheGatewayClient{s.a, s.b} {
				for _, rev := range []uint64{0, oldRev, newRev} {
					var response *pb.GetResponse
					s.waitRead(
						clients,
						&pb.GetRequest{Key: hotKey, Rev: rev},
						func(r *pb.GetResponse) bool {
							response = r
							return true
						},
					)
					if response.Status != pb.GetStatus_GET_STATUS_MISS {
						allMissing = false
					}
				}
			}
			if allMissing {
				return
			}
		}
		t.Fatal("key did not expire in both regions after reads stopped")
	})
}

const overflowObsolete = "obsolete-at-snapshot"

type outboxOverflowCase struct {
	put            func(string, []byte) uint64
	seed           func(uint64, []byte)
	pause          func() func()
	remove         func(string)
	ackWhilePaused func(int, string, uint64, []byte)
	overflowed     func()
	postResume     func()
}

// Keep the ordinary E2E and chaos workload in lockstep. Only fault
// injection and observations vary with the particular fixture.
func exerciseOutboxOverflow(limit int, h outboxOverflowCase) {
	h.seedValue()
	resume := h.overflow(limit)
	resume()
	h.postResume()
}

func (h outboxOverflowCase) seedValue() {
	old := []byte("old")
	h.seed(h.put(overflowObsolete, old), old)
}

func (h outboxOverflowCase) overflow(limit int) func() {
	resume := h.pause()
	h.remove(overflowObsolete)
	for n := 1; n <= limit+1; n++ {
		key := fmt.Sprintf("outbox-overflow/%d", n)
		data := fmt.Append(nil, n)
		h.ackWhilePaused(n, key, h.put(key, data), data)
	}
	h.overflowed()
	return resume
}

func (s *replicationStack) waitOverflowFailover() {
	s.t.Helper()
	s.waitRead(s.bGateway, &pb.GetRequest{Key: overflowObsolete}, func(r *pb.GetResponse) bool {
		return r.GetStatus() == pb.GetStatus_GET_STATUS_MISS && r.GetServedBy().GetRegion() == "region-a"
	})
}

type replicationStack struct {
	t        *testing.T
	ctx      context.Context
	docker   *client.Client
	compose  func(context.Context, ...string) (string, error)
	a, b, c  []pb.CacheGatewayClient
	bGateway []pb.CacheGatewayClient
}

func newReplicationStack(t *testing.T) *replicationStack {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	t.Cleanup(cancel)

	docker, err := client.NewClientWithOpts(
		client.FromEnv,
		client.WithAPIVersionNegotiation(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })

	pingCtx, cancelPing := context.WithTimeout(ctx, 10*time.Second)
	_, err = docker.Ping(pingCtx)
	cancelPing()
	if err != nil {
		t.Fatalf("Docker required for e2e: %v", err)
	}

	manifest, err := filepath.Abs("../../compose.replication.yaml")
	if err != nil {
		t.Fatal(err)
	}

	project := "oracache-replication-e2e-" + uuid.NewString()
	image := os.Getenv("ORACACHE_CP_IMAGE")
	build := image == ""
	if build {
		image = project + ":local"
	} else if _, _, err := docker.ImageInspectWithRaw(ctx, image); err != nil {
		t.Fatalf("prebuilt ORACACHE_CP_IMAGE %q required: %v", image, err)
	}

	override := "services:\n"
	for _, region := range []string{"a", "b", "c"} {
		for i := 1; i <= 3; i++ {
			override += fmt.Sprintf(
				"  %s-%d:\n"+
					"    command: [\"--node-id=%s-%d\", \"--peer-id=%d\", "+
					"\"--ttl=%s\", \"--max-bytes=32000\"]\n",
				region, i, region, i, i, replicationTestTTL.String(),
			)
		}
	}

	overridePath := filepath.Join(t.TempDir(), "ttl-override.yaml")
	if err := os.WriteFile(overridePath, []byte(override), 0600); err != nil {
		t.Fatal(err)
	}

	compose := func(ctx context.Context, args ...string) (string, error) {
		base := []string{
			"compose",
			"--project-name", project,
			"-f", manifest,
			"-f", overridePath,
		}

		cmd := exec.CommandContext(ctx, "docker", append(base, args...)...)
		cmd.Dir = "../.."
		cmd.Env = append(
			os.Environ(),
			"COMPOSE_PROFILES=",
			"ORACACHE_CP_IMAGE="+image,
			"ORACACHE_REPLICATION_PORT=0",
			"ORACACHE_OUTBOX_LIMIT=8",
			"ORACACHE_READ_LAG_LIMIT=3",
		)

		data, err := cmd.Output()
		if exit, ok := err.(*exec.ExitError); ok {
			err = fmt.Errorf("%w: %s", err, exit.Stderr)
		}
		return strings.TrimSpace(string(data)), err
	}

	t.Logf("Compose project: %s", project)

	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()

		if t.Failed() {
			data, err := compose(cleanup, "ps", "--all")
			t.Logf("Compose status: %v\n%s", err, data)

			data, err = compose(cleanup, "logs", "--no-color", "--tail=100")
			t.Logf("Compose logs: %v\n%s", err, data)
		}

		if data, err := compose(
			cleanup, "down", "--volumes", "--remove-orphans",
		); err != nil {
			t.Errorf("compose down: %v\n%s", err, data)
		}

		if build {
			if _, _, err := docker.ImageInspectWithRaw(cleanup, image); err == nil {
				if data, err := exec.CommandContext(
					cleanup, "docker", "image", "rm", image,
				).CombinedOutput(); err != nil {
					t.Errorf("remove test image: %v\n%s", err, data)
				}
			}
		}
	})

	if build {
		if data, err := compose(ctx, "build", "cp-api"); err != nil {
			t.Fatalf("compose build: %v\n%s", err, data)
		}
	}

	if data, err := compose(
		ctx,
		"up", "-d", "--no-build", "--wait", "--wait-timeout", "60",
		"cp-api", "a-1", "a-2", "a-3", "b-1", "b-2", "b-3",
		"c-1", "c-2", "c-3", "api-gateway-b", "api-gateway-c",
	); err != nil {
		t.Fatalf("compose up: %v\n%s", err, data)
	}

	s := &replicationStack{
		t:       t,
		ctx:     ctx,
		docker:  docker,
		compose: compose,
	}

	for _, group := range []struct {
		region string
		out    *[]pb.CacheGatewayClient
	}{{"a", &s.a}, {"b", &s.b}} {
		for i := 1; i <= 3; i++ {
			service := fmt.Sprintf("%s-%d", group.region, i)
			endpoint, err := compose(ctx, "port", service, "28091")
			if err != nil {
				t.Fatalf("compose port %s: %v\n%s", service, err, endpoint)
			}

			conn, err := grpc.NewClient(
				endpoint,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			*group.out = append(*group.out, pb.NewCacheGatewayClient(conn))
		}
	}

	for _, gateway := range []struct {
		name string
		out  *[]pb.CacheGatewayClient
	}{{"api-gateway-b", &s.bGateway}, {"api-gateway-c", &s.c}} {
		endpoint, err := compose(ctx, "port", gateway.name, "28080")
		if err != nil {
			t.Fatalf("compose port %s: %v\n%s", gateway.name, err, endpoint)
		}
		conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		*gateway.out = []pb.CacheGatewayClient{pb.NewCacheGatewayClient(conn)}
	}
	s.waitForReplication()
	return s
}

func (s *replicationStack) waitForReplication() {
	s.t.Helper()
	const key = "replication-readiness"
	rev := s.put(key, []byte("ready"))
	read := &pb.GetRequest{Key: key, Rev: rev, Hints: &pb.RoutingHints{LocalOnly: true}}
	// A read on the master refreshes the probe's TTL while the sender is
	// still discovering the replicas. Each gateway must serve the probe locally.
	s.waitRead(s.a, read, func(master *pb.GetResponse) bool {
		if master.GetStatus() != pb.GetStatus_GET_STATUS_HIT || master.GetRev() != rev {
			return false
		}
		for _, gateway := range []pb.CacheGatewayClient{s.bGateway[0], s.c[0]} {
			ctx, cancel := context.WithTimeout(s.ctx, time.Second)
			got, err := gateway.Get(ctx, read)
			cancel()
			if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_HIT || got.GetRev() != rev {
				return false
			}
		}
		return true
	})
	s.delete(key)
	s.waitMissing(s.bGateway, key)
	s.waitMissing(s.c, key)
}

func (s *replicationStack) containerID(service string) string {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()

	data, err := s.compose(ctx, "ps", "--all", "--quiet", service)
	if err != nil {
		s.t.Fatalf("compose ps %s: %v\n%s", service, err, data)
	}

	ids := strings.Fields(data)
	if len(ids) != 1 {
		s.t.Fatalf("expected one container for %s, got %q", service, data)
	}
	return ids[0]
}

func (s *replicationStack) sourceLeader() pb.CacheGatewayClient {
	s.t.Helper()
	return s.waitRead(s.a, &pb.GetRequest{Key: "readiness"}, func(r *pb.GetResponse) bool {
		return r.Status == pb.GetStatus_GET_STATUS_MISS
	})
}

func (s *replicationStack) put(key string, data []byte) uint64 {
	s.t.Helper()
	leader := s.sourceLeader()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	out, err := leader.Put(ctx, &pb.PutRequest{Key: key, Data: data})
	if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK || out.GetRev() == 0 {
		s.t.Fatalf("Put %q: response=%v error=%v", key, out, err)
	}
	return out.Rev
}

func (s *replicationStack) delete(key string) {
	s.t.Helper()
	leader := s.sourceLeader()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	out, err := leader.Delete(ctx, &pb.DeleteRequest{Key: key})
	if err != nil || out.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED {
		s.t.Fatalf("Delete %q: response=%v error=%v", key, out, err)
	}
}

func (s *replicationStack) waitVersion(clients []pb.CacheGatewayClient, key string, rev uint64, data []byte, latest uint64) {
	s.t.Helper()
	s.waitRead(clients, &pb.GetRequest{Key: key, Rev: rev, Hints: &pb.RoutingHints{LocalOnly: true}}, func(r *pb.GetResponse) bool {
		return r.Status == pb.GetStatus_GET_STATUS_HIT && r.Rev == rev &&
			r.LatestRev == latest && bytes.Equal(r.Data, data)
	})
}

func (s *replicationStack) waitMissing(clients []pb.CacheGatewayClient, key string) {
	s.t.Helper()
	s.waitRead(clients, &pb.GetRequest{Key: key, Hints: &pb.RoutingHints{LocalOnly: true}}, func(r *pb.GetResponse) bool {
		return r.Status == pb.GetStatus_GET_STATUS_MISS
	})
}

func (s *replicationStack) waitRead(clients []pb.CacheGatewayClient, req *pb.GetRequest, matches func(*pb.GetResponse) bool) pb.CacheGatewayClient {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 45*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var last *pb.GetResponse
	var lastErr error
	for {
		for _, c := range clients {
			attempt, cancel := context.WithTimeout(ctx, time.Second)
			got, err := c.Get(attempt, req)
			cancel()
			if err == nil {
				last = got
				if matches(got) {
					return c
				}
			}
			lastErr = err
		}
		select {
		case <-ctx.Done():
			s.t.Fatalf("waiting for Get %v: last response=%v error=%v: %v", req, last, lastErr, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *replicationStack) pauseSlave() func() {
	s.t.Helper()
	var paused []string
	resume := func() {
		s.t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		var remaining []string
		for _, id := range paused {
			if err := s.docker.ContainerUnpause(ctx, id); err != nil {
				s.t.Errorf("unpause slave %s: %v", id, err)
				remaining = append(remaining, id)
			}
		}
		paused = remaining
	}
	s.t.Cleanup(resume)
	for i := 1; i <= 3; i++ {
		containerID := s.containerID(fmt.Sprintf("b-%d", i))
		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		err := s.docker.ContainerPause(ctx, containerID)
		cancel()
		if err != nil {
			s.t.Fatalf("pause slave b-%d: %v", i, err)
		}
		paused = append(paused, containerID)
	}
	return resume
}
