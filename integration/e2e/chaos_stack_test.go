//go:build e2e && chaos

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/api/types/volume"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
	"github.com/docker/go-connections/nat"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go/modules/compose"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fixtureFields map[string]any

type chaosFixture struct {
	compose  fixtureFields
	config   fixtureFields
	services []string
}

const chaosToolboxImage = "postgres:16-alpine@sha256:aa6cb33cf4c19c765cefcf48d96176258800870a9a1e930ad126200f9d825139"

func startChaosFixture(t *testing.T, r *chaosReport, dir string, f chaosFixture) *chaosStack {
	t.Helper()
	writeFixture(t, filepath.Join(dir, "cp.json"), f.config, 0644) // Readable by the CP's container UID.
	manifest := filepath.Join(dir, "compose.json")
	writeFixture(t, manifest, f.compose, 0600)
	return newChaosStack(t, r, manifest, f.services...)
}

func writeFixture(t *testing.T, path string, body any, mode os.FileMode) {
	t.Helper()
	data, err := json.MarshalIndent(body, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

// One process per scenario: Testcontainers' reaper is process-scoped.
type chaosStack struct {
	t      *testing.T
	r      *chaosReport
	ctx    context.Context
	stack  compose.ComposeStack
	docker *client.Client
	http   *http.Client
}

func newChaosStack(t *testing.T, r *chaosReport, manifest string, services ...string) *chaosStack {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	docker, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	ping, done := context.WithTimeout(ctx, 10*time.Second)
	_, err = docker.Ping(ping)
	done()
	if err != nil {
		t.Fatalf("Docker required for chaos tests: %v", err)
	}
	image := os.Getenv("ORACACHE_CP_IMAGE")
	if image == "" {
		t.Fatal("set ORACACHE_CP_IMAGE to the prebuilt test image")
	}
	img, _, err := docker.ImageInspectWithRaw(ctx, image)
	if err != nil {
		t.Fatalf("prebuilt ORACACHE_CP_IMAGE: %v", err)
	}
	r.measure("image_id", img.ID)
	project := "oracache-chaos-" + uuid.NewString()
	r.measure("compose_project", project)
	stack, err := compose.NewDockerComposeWith(
		compose.WithStackFiles(manifest),
		compose.StackIdentifier(project),
	)
	if err != nil {
		t.Fatal(err)
	}
	holdComposeSession(t, ctx)
	t.Cleanup(func() {
		r.cleanupStarted()
		if t.Failed() {
			captureFixtureDiagnostics(t, docker, project)
		}
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		// Compose may return nil while a volume was still in use during
		// teardown. Repeat only this UUID-scoped Down, never a global prune.
		for attempt := 1; attempt <= 3; attempt++ {
			downErr := stack.Down(cleanup, compose.RemoveOrphans(true), compose.RemoveVolumes(true))
			left, err := projectResources(cleanup, docker, project)
			if err != nil {
				t.Errorf("verify compose cleanup: %v (down error=%v)", err, downErr)
				return
			}
			if left == 0 {
				r.measure("cleanup_attempts", attempt)
				r.phase("cleanup_verified")
				return
			}
			if attempt == 3 {
				t.Errorf("cleanup left %d project resources (down error=%v)", left, downErr)
				captureFixtureDiagnostics(t, docker, project)
			}
		}
	})
	if err := stack.WithEnv(map[string]string{"ORACACHE_CP_IMAGE": image}).Up(ctx, compose.Wait(true), compose.RunServices(services...)); err != nil {
		t.Fatalf("compose up: %v", err)
	}

	s := &chaosStack{t: t, r: r, ctx: ctx, stack: stack, docker: docker, http: &http.Client{Timeout: 5 * time.Second}}
	t.Cleanup(s.http.CloseIdleConnections)
	return s
}

func (s *chaosStack) serviceID(name string) string {
	s.t.Helper()
	c, err := s.stack.ServiceContainer(s.ctx, name)
	if err != nil {
		s.t.Fatal(err)
	}
	return c.GetContainerID()
}

func (s *chaosStack) endpoint(name string, port nat.Port, scheme string) string {
	s.t.Helper()
	c, err := s.stack.ServiceContainer(s.ctx, name)
	if err != nil {
		s.t.Fatal(err)
	}
	addr, err := c.PortEndpoint(s.ctx, port, scheme)
	if err != nil {
		s.t.Fatal(err)
	}
	return addr
}

func (s *chaosStack) gateway(service, region string) pb.CacheGatewayClient {
	s.t.Helper()
	conn, err := grpc.NewClient(s.endpoint(service, "28080/tcp", ""), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = conn.Close() })
	c := pb.NewCacheGatewayClient(conn)
	waitGeo(s.t, s.ctx, service+" local route", func(ctx context.Context) error {
		got, err := c.Get(ctx, &pb.GetRequest{Key: "readiness"})
		if err != nil {
			return err
		}
		if got.GetStatus() != pb.GetStatus_GET_STATUS_MISS || got.GetServedBy().GetRegion() != region || got.GetServedBy().GetFailover() {
			return fmt.Errorf("status=%s served in %s", got.GetStatus(), got.GetServedBy().GetRegion())
		}
		return nil
	})
	return c
}

// stopNodes targets only services in this scenario's project. A pause is
// reversible; a killed in-memory group is never restarted under its old ID.
func (s *chaosStack) stopNodes(kill bool, names ...string) func() {
	s.t.Helper()
	type target struct{ name, id string }
	nodes := make([]target, 0, len(names))
	for _, name := range names {
		nodes = append(nodes, target{name, s.serviceID(name)})
	}
	var paused []target
	resume := func() {
		s.t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for _, node := range paused {
			if err := s.docker.ContainerUnpause(ctx, node.id); err != nil {
				s.t.Errorf("unpause %s: %v", node.name, err)
				continue
			}
			info, err := s.docker.ContainerInspect(ctx, node.id)
			if err != nil || info.State == nil || !info.State.Running || info.State.Paused {
				s.t.Errorf("unpause %s not confirmed: %v", node.name, err)
				continue
			}
			s.r.phase("resumed " + node.name)
		}
		paused = nil
	}
	if !kill {
		s.t.Cleanup(resume)
	}
	ctx, cancel := context.WithTimeout(s.ctx, 20*time.Second)
	defer cancel()
	for _, node := range nodes {
		if kill {
			if err := s.docker.ContainerKill(ctx, node.id, "SIGKILL"); err != nil {
				s.t.Fatalf("kill %s: %v", node.name, err)
			}
		} else {
			if err := s.docker.ContainerPause(ctx, node.id); err != nil {
				s.t.Fatalf("pause %s: %v", node.name, err)
			}
			paused = append(paused, node)
		}
	}
	for _, node := range nodes {
		info, err := s.docker.ContainerInspect(ctx, node.id)
		if err != nil || info.State == nil {
			s.t.Fatalf("inspect %s: %v", node.name, err)
		}
		st := info.State
		if kill {
			if st.Status != "exited" || st.ExitCode != 137 || st.OOMKilled {
				s.t.Fatalf("SIGKILL not confirmed for %s: state=%s code=%d oom=%t", node.name, st.Status, st.ExitCode, st.OOMKilled)
			}
			s.r.phase("killed " + node.name)
		} else {
			if !st.Running || !st.Paused {
				s.t.Fatalf("pause not confirmed for %s: state=%s", node.name, st.Status)
			}
			s.r.phase("paused " + node.name)
		}
	}
	return resume
}

// Query only the disposable project created by this test, including stopped
// containers. A missing Docker connection is not proof of cleanup.
func projectResources(ctx context.Context, docker *client.Client, project string) (int, error) {
	byProject := filters.NewArgs(filters.Arg("label", "com.docker.compose.project="+project))
	c, err := docker.ContainerList(ctx, container.ListOptions{All: true, Filters: byProject})
	if err != nil {
		return 0, fmt.Errorf("list project containers: %w", err)
	}
	n, err := docker.NetworkList(ctx, network.ListOptions{Filters: byProject})
	if err != nil {
		return 0, fmt.Errorf("list project networks: %w", err)
	}
	v, err := docker.VolumeList(ctx, volume.ListOptions{Filters: byProject})
	if err != nil {
		return 0, fmt.Errorf("list project volumes: %w", err)
	}
	return len(c) + len(n) + len(v.Volumes), nil
}

// Capture only project-labeled state and the last lines of each disposable
// service, before teardown. Don't dump environment, mounts or daemon configs.
func captureFixtureDiagnostics(t *testing.T, docker *client.Client, project string) {
	t.Helper()
	report := os.Getenv("ORACACHE_CHAOS_REPORT")
	if report == "" {
		return
	}
	ctx, stop := context.WithTimeout(context.Background(), 12*time.Second)
	defer stop()
	scoped := filters.NewArgs(filters.Arg("label", "com.docker.compose.project="+project))
	containers, err := docker.ContainerList(ctx, container.ListOptions{All: true, Filters: scoped})
	if err != nil {
		t.Logf("collect fixture diagnostics: %v", err)
		return
	}
	dir := filepath.Join(filepath.Dir(report), "docker")
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Logf("create diagnostics directory: %v", err)
		return
	}
	type serviceState struct {
		Service   string `json:"service"`
		Status    string `json:"status"`
		Running   bool   `json:"running"`
		Paused    bool   `json:"paused"`
		OOMKilled bool   `json:"oom_killed"`
		ExitCode  int    `json:"exit_code"`
	}
	var states []serviceState
	for _, c := range containers {
		service := c.Labels["com.docker.compose.service"]
		if service == "" || filepath.Base(service) != service || service == "." || service == ".." {
			continue
		}
		state := serviceState{Service: service, Status: c.Status}
		if info, err := docker.ContainerInspect(ctx, c.ID); err == nil && info.State != nil {
			state.Running = info.State.Running
			state.Paused = info.State.Paused
			state.OOMKilled = info.State.OOMKilled
			state.ExitCode = info.State.ExitCode
		}
		states = append(states, state)
		rc, err := docker.ContainerLogs(ctx, c.ID, container.LogsOptions{ShowStdout: true, ShowStderr: true, Timestamps: true, Tail: "100"})
		if err != nil {
			t.Logf("logs for fixture %s: %v", service, err)
			continue
		}
		f, err := os.Create(filepath.Join(dir, service+".log"))
		if err == nil {
			_, err = stdcopy.StdCopy(f, f, io.LimitReader(rc, 128<<10))
			_ = f.Close()
		}
		_ = rc.Close()
		if err != nil {
			t.Logf("write fixture %s diagnostic: %v", service, err)
		}
	}
	data, err := json.MarshalIndent(states, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "status.json"), data, 0600)
	}
	if err != nil {
		t.Logf("serialize fixture states: %v", err)
	}
}
