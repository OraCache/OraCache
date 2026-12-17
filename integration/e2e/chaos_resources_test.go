//go:build e2e && chaos

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/docker/docker/api/types/container"
)

func TestChaosStorageMemoryBudget(t *testing.T) {
	const budget = 32 << 10
	var s *localChaos
	var address string
	var hot, cold, third, fourth uint64
	key := func(label string) string { return "lru/" + label }
	payload := bytes.Repeat([]byte{0, 255}, 5<<10)
	put := func(label string) uint64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(s.ctx, 4*time.Second)
		defer cancel()
		v, err := s.cache.Put(ctx, &pb.PutRequest{Key: key(label), Data: payload})
		if err != nil || v.GetStatus() != pb.PutStatus_PUT_STATUS_OK || v.GetRev() == 0 {
			t.Fatalf("Put %s: %v %v", label, v, err)
		}
		return v.GetRev()
	}
	read := func(label string, rev uint64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(s.ctx, 4*time.Second)
		defer cancel()
		got, err := s.cache.Get(ctx, &pb.GetRequest{Key: key(label)})
		if err != nil {
			t.Fatal(err)
		}
		if rev == 0 {
			if got.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
				t.Fatalf("%s was not evicted: %v", label, got.GetStatus())
			}
		} else if got.GetStatus() != pb.GetStatus_GET_STATUS_HIT || got.GetRev() != rev || !bytes.Equal(got.GetData(), payload) {
			t.Fatalf("confirmed %s did not survive at rev %d: %s rev %d", label, rev, got.GetStatus(), got.GetRev())
		}
	}
	runChaosScenario(t,
		chaosStep{"хранилище с фиксированным лимитом и двумя подтверждёнными ключами", func() {
			s = startLocalChaos(t, "storage-memory-budget", 1, localOptions{storeLimit: budget})
			leader := s.before.Write[0].NodeID
			address = s.endpoint(leader, "28191/tcp", "http")
			hot, cold = put("hot"), put("cold")
		}},
		chaosStep{"читаем более старый ключ и добавляем записи сверх лимита", func() {
			read("cold", cold)
			before, err := s.progress(s.ctx, address)
			if err != nil {
				t.Fatal(err)
			}
			read("hot", hot)
			waitGeo(t, s.ctx, "replicated LRU read batch", func(ctx context.Context) error {
				after, err := s.progress(ctx, address)
				if err != nil {
					return err
				}
				if after.AppliedIndex <= before.AppliedIndex {
					return fmt.Errorf("read batch not yet applied (%d)", after.AppliedIndex)
				}
				return nil
			})
			third, fourth = put("third"), put("fourth")
		}},
		chaosStep{"вытесняется холодный ключ, а прочитанный и новые ключи доступны", func() {
			read("cold", 0)
			read("hot", hot)
			read("third", third)
			read("fourth", fourth)
			mem, err := chaosMetric(s.ctx, address+"/metrics", "oracache_storage_accounted_bytes", nil)
			if err != nil || mem > budget || mem < float64(3*len(payload)) {
				t.Fatalf("accounted bytes %.0f; budget %d; %v", mem, budget, err)
			}
			s.r.measure("store_budget_bytes", budget)
			s.r.measure("store_accounted_bytes", mem)
			s.r.phase("bounded Store evicted the cold key, not the older touched key")
		}},
	)
}

func TestChaosStorageContainerOOM(t *testing.T) {
	var s *localChaos
	var id string
	var start time.Time
	runChaosScenario(t,
		chaosStep{"трёхузловая группа с подтверждёнными записями", func() {
			s = newLocalChaos(t, "storage-container-oom", 1)
			victim := s.followers()[0]
			id = s.serviceID(victim)
		}},
		chaosStep{"ограничиваем память одной ведомой реплики и продолжаем запись", func() {
			raw, err := s.docker.ContainerStatsOneShot(s.ctx, id)
			if err != nil {
				t.Fatalf("read disposable follower memory usage: %v", err)
			}
			var stats container.StatsResponse
			err = json.NewDecoder(raw.Body).Decode(&stats)
			_ = raw.Body.Close()
			if err != nil || stats.MemoryStats.Usage == 0 {
				t.Fatalf("read usable follower memory sample: usage=%d err=%v", stats.MemoryStats.Usage, err)
			}
			// Leave room above current usage so the follower reaches the limit through
			// Raft traffic after the update has completed.
			const headroom = 2 << 20
			limit := max(6<<20, int64(stats.MemoryStats.Usage)+headroom)
			if _, err := s.docker.ContainerUpdate(s.ctx, id, container.UpdateConfig{Resources: container.Resources{Memory: limit, MemorySwap: limit}}); err != nil {
				t.Fatalf("set disposable follower memory limit: %v", err)
			}
			s.r.measure("follower_container_initial_bytes", stats.MemoryStats.Usage)
			s.r.measure("follower_container_limit_bytes", limit)
			start = time.Now()
			// Keep the write budget bounded and stop as soon as the follower exits.
			for i := range 512 {
				info, err := s.docker.ContainerInspect(s.ctx, id)
				if err != nil || info.State == nil {
					t.Fatalf("inspect constrained follower: %v", err)
				}
				if !info.State.Running {
					break
				}
				call, cancel := context.WithTimeout(s.ctx, 3*time.Second)
				_, err = s.write(call, 0, "follower_constrained")
				cancel()
				if err != nil {
					t.Fatalf("write %d with constrained follower: %v", i+1, err)
				}
			}
		}},
		chaosStep{"подтверждается OOM этого контейнера, а оставшийся кворум обслуживает операции и сверку", func() {
			var evidence string
			var kernelErr error
			readKernelLog := os.Getenv("ORACACHE_CHAOS_KERNEL_OOM") == "1"
			waitGeo(t, s.ctx, "follower cgroup OOM termination", func(ctx context.Context) error {
				info, err := s.docker.ContainerInspect(ctx, id)
				if err != nil {
					return err
				}
				if info.State == nil || info.State.Running || info.State.ExitCode != 137 {
					return fmt.Errorf("not a confirmed OOM: %+v", info.State)
				}
				if info.State.OOMKilled {
					evidence = "docker_inspect"
					return nil
				}
				// The runner's Docker daemon can miss the OOM notification when the
				// task exits. Require a kernel OOM record for this exact cgroup.
				if readKernelLog {
					readKernelLog = false
					log, err := exec.CommandContext(ctx, "sudo", "-n", "dmesg", "--color=never").Output()
					kernelErr = err
					if err == nil && kernelKilledFixture(string(log), id) {
						evidence = "kernel_memcg"
						return nil
					}
				}
				return fmt.Errorf("exit 137 without Docker or matching kernel OOM evidence (kernel log error: %v)", kernelErr)
			})
			s.r.measure("to_oom_ms", time.Since(start).Milliseconds())
			s.r.measure("oom_confirmation", evidence)
			s.r.phase("dedicated follower cgroup OOM confirmed")
			s.requireOps(0, "remaining_quorum_after_oom", true)
			s.verify(0, "remaining_quorum_after_oom")
		}},
	)
}

func kernelKilledFixture(log, id string) bool {
	for line := range strings.SplitSeq(log, "\n") {
		if !strings.Contains(line, "oom-kill:constraint=CONSTRAINT_MEMCG,") ||
			!strings.Contains(line, ",task=storage-node,") {
			continue
		}
		for field := range strings.SplitSeq(line, ",") {
			cgroup, ok := strings.CutPrefix(field, "oom_memcg=")
			if ok && (path.Base(cgroup) == id || path.Base(cgroup) == "docker-"+id+".scope") {
				return true
			}
		}
	}
	return false
}

func TestChaosReportKernelOOMEvidence(t *testing.T) {
	const entry = "[123.456] oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/system.slice/docker-follower.scope,task=storage-node,pid=234,uid=65532"
	if !kernelKilledFixture(entry, "follower") {
		t.Fatal("expected OOM evidence for the fixture's cgroup")
	}
	for _, invalid := range []string{
		"storage-node exited 137",
		strings.Replace(entry, "CONSTRAINT_MEMCG", "CONSTRAINT_NONE", 1),
		strings.Replace(entry, "docker-follower.scope", "docker-other.scope", 1),
		strings.Replace(entry, "task=storage-node", "task=other", 1),
	} {
		if kernelKilledFixture(invalid, "follower") {
			t.Fatalf("unexpected OOM confirmation: %s", invalid)
		}
	}
}
