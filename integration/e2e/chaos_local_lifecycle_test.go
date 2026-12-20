//go:build e2e && chaos

package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	cp "github.com/OraCache/oracache/gen/controlplane/v1"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	mpb "github.com/OraCache/oracache/gen/membership/v1"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/go-connections/nat"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func (s *chaosStack) grpcConn(service string, port nat.Port) *grpc.ClientConn {
	s.t.Helper()
	c, err := grpc.NewClient(s.endpoint(service, port, ""), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = c.Close() })
	return c
}

func (s *chaosStack) startService(service string) {
	s.t.Helper()
	id := s.serviceID(service)
	if err := s.docker.ContainerStart(s.ctx, id, container.StartOptions{}); err != nil {
		s.t.Fatalf("start %s: %v", service, err)
	}
	info, err := s.docker.ContainerInspect(s.ctx, id)
	if err != nil || info.State == nil || !info.State.Running || info.State.Paused {
		s.t.Fatalf("restart of %s did not result in a running process: %v", service, err)
	}
	s.r.phase("started " + service)
}

func TestChaosGatewayRestart(t *testing.T) {
	var s *localChaos
	var backup pb.CacheGatewayClient
	var next string
	var start time.Time
	runChaosScenario(t,
		chaosStep{"два шлюза обслуживают одну группу Raft", func() {
			s = startLocalChaos(t, "gateway-restart", 1, localOptions{backup: true})
			backup = s.gateway("api-backup", "region-a")
		}},
		chaosStep{"останавливаем исходный шлюз и меняем лидера при работающем резервном шлюзе", func() {
			s.stopNodes(true, "api-gateway")
			start = time.Now()
			s.requireOps(0, "gateway_stopped", false)
			s.cache = backup
			s.requireOps(0, "backup_serves", true)
			s.verify(0, "backup_serves")
			s.stopNodes(true, s.before.Write[0].NodeID)
			next = waitCPRoute(t, s.ctx, s.endpoint("api-backup", "9466/tcp", "http")+"/routes", s.before.Write[0].NodeID).Write[0].NodeID
			s.requireOps(0, "backup_rerouted", true)
		}},
		chaosStep{"исходный шлюз после запуска обслуживает операции через нового лидера", func() {
			s.startService("api-gateway")
			restored := time.Now()
			// A Docker restart may reallocate fixture-only random published ports.
			// Resolve them again; the restarted Gateway must repopulate its own map.
			s.cache = s.gateway("api-gateway", "region-a")
			s.statusURL = s.endpoint("api-gateway", "9466/tcp", "http")
			s.recover(restored)
			if got := waitCPRoute(t, s.ctx, s.statusURL+"/routes", s.before.Write[0].NodeID).Write[0].NodeID; got != next {
				t.Fatalf("restarted gateway routes to %s, expected current leader %s", got, next)
			}
			s.r.measure("gateway_fault_to_recovery_ms", time.Since(start).Milliseconds())
		}},
	)
}

type replicaProgress struct {
	Role                         string
	LeaderID, Term, AppliedIndex uint64
}

func (s *localChaos) progress(ctx context.Context, url string) (replicaProgress, error) {
	var v replicaProgress
	err := s.proxyAPI(ctx, url+"/status", http.MethodGet, nil, &v)
	return v, err
}

func TestChaosRaftLeaderNetworkIsolation(t *testing.T) {
	var s *localChaos
	var old, id, oldURL, netID string
	var oldAPI pb.CacheGatewayClient
	var before replicaProgress
	var restore func()
	var start time.Time
	reconnected := false
	runChaosScenario(t,
		chaosStep{"три голосующие реплики обмениваются сообщениями Raft по отдельной сети", func() {
			s = startLocalChaos(t, "raft-leader-network-isolation", 1, localOptions{raftNetwork: true})
			old = s.before.Write[0].NodeID
			id = s.serviceID(old)
			oldAPI = pb.NewCacheGatewayClient(s.grpcConn(old, "28091/tcp"))
			oldURL = s.endpoint(old, "28191/tcp", "http")
			var err error
			before, err = s.progress(s.ctx, oldURL)
			if err != nil || before.Role != "StateLeader" {
				t.Fatalf("leader state: %+v %v", before, err)
			}
			info, err := s.docker.ContainerInspect(s.ctx, id)
			if err != nil || info.NetworkSettings == nil {
				t.Fatalf("inspect isolated fixture node: %v", err)
			}
			endpoint := info.NetworkSettings.Networks
			var raft *network.EndpointSettings
			for name, candidate := range endpoint {
				if strings.HasSuffix(name, "_raft") {
					raft = candidate
				}
			}
			if raft == nil || raft.NetworkID == "" {
				t.Fatal("missing dedicated Raft network")
			}
			netID = raft.NetworkID
			restore = func() {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				if err := s.docker.NetworkConnect(ctx, netID, id, &network.EndpointSettings{Aliases: raft.Aliases}); err != nil {
					t.Errorf("restore dedicated Raft network: %v", err)
				}
			}
		}},
		chaosStep{"отключаем старого лидера от сети Raft, сохраняя клиентский доступ", func() {
			start = time.Now()
			if err := s.docker.NetworkDisconnect(s.ctx, netID, id, false); err != nil {
				t.Fatalf("disconnect dedicated Raft network: %v", err)
			}
			s.r.phase("old leader detached from Raft network only")
			waitGeo(t, s.ctx, "client-side HTTP endpoint of isolated node remains reachable", func(ctx context.Context) error {
				_, err := s.progress(ctx, oldURL)
				return err
			})
			t.Cleanup(func() {
				if !reconnected {
					restore()
				}
			})
		}},
		chaosStep{"большинство обслуживает операции, история линеаризуема, а после восстановления данные сходятся", func() {
			assertNoAck := func(key string) {
				t.Helper()
				ctx, cancel := context.WithTimeout(s.ctx, 1300*time.Millisecond)
				defer cancel()
				ack, err := oldAPI.Put(ctx, &pb.PutRequest{Key: key, Data: []byte("must not commit")})
				if err == nil || (status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded && status.Code(err) != codes.FailedPrecondition) {
					t.Fatalf("isolated old leader unexpectedly handled Put: %v %v", ack, err)
				}
				s.r.measure("isolated_put_"+key, status.Code(err).String())
			}
			assertNoAck("isolated-before-election")
			next := waitCPRoute(t, s.ctx, s.statusURL+"/routes", old).Write[0].NodeID
			s.requireOps(0, "majority_available", true)
			s.verify(0, "majority_available")
			assertNoAck("isolated-after-election")
			nextURL := s.endpoint(next, "28191/tcp", "http")
			majority, err := s.progress(s.ctx, nextURL)
			if err != nil || majority.Role != "StateLeader" || majority.Term <= before.Term {
				t.Fatalf("no new-term majority leader: %+v %v", majority, err)
			}
			s.r.measure("election_ms", time.Since(start).Milliseconds())
			history := s.exerciseRegister("network_partition")
			s.recordRegisterHistory(history)
			restore()
			reconnected = true
			restored := time.Now()
			waitGeo(t, s.ctx, "original leader applied the majority log", func(ctx context.Context) error {
				got, err := s.progress(ctx, oldURL)
				if err != nil {
					return err
				}
				if got.Term < majority.Term || got.AppliedIndex < majority.AppliedIndex || got.LeaderID != majority.LeaderID {
					return fmt.Errorf("old=%+v majority=%+v", got, majority)
				}
				return nil
			})
			s.recover(restored)
			for _, key := range []string{"isolated-before-election", "isolated-after-election"} {
				ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
				res, err := s.cache.Get(ctx, &pb.GetRequest{Key: key})
				cancel()
				if err != nil || res.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
					t.Fatalf("unacknowledgeable old-leader write survived: %s %v %v", key, res, err)
				}
			}
		}},
	)
}

func (s *localChaos) cpMembership(client cp.ControlPlaneAPIClient, match func(*cp.GroupMembership) bool) *cp.GroupMembership {
	s.t.Helper()
	var got *cp.GroupMembership
	waitGeo(s.t, s.ctx, "CP membership heartbeat", func(ctx context.Context) error {
		res, err := client.GetConfig(ctx, &cp.GetConfigRequest{Kind: cp.AgentKind_AGENT_KIND_GATEWAY, NodeId: "fixture-gateway"})
		if err != nil {
			return err
		}
		for _, m := range res.GetConfig().GetMemberships() {
			if m.GetGroupId() == localChaosGroup && m.GetConfirmed() && match(m) {
				got = m
				return nil
			}
		}
		return fmt.Errorf("no confirmed membership satisfying fixture state")
	})
	return got
}

func membershipHas(m *cp.GroupMembership, id uint64, learner bool) bool {
	for _, p := range m.GetMembers() {
		if p.GetPeerId() == id && p.GetLearner() == learner && p.GetVoter() != learner {
			return true
		}
	}
	return false
}

func (s *localChaos) changeWithClientTraffic(req *mpb.ChangeMembershipRequest) {
	s.t.Helper()
	leader := waitCPRoute(s.t, s.ctx, s.statusURL+"/routes", "").Write[0].NodeID
	admin := mpb.NewMembershipAdminClient(s.grpcConn(leader, "28091/tcp"))
	res := make(chan error, 1)
	done := make(chan struct{})
	ctx, stop := context.WithTimeout(s.ctx, 20*time.Second)
	defer func() { stop(); <-done }()
	go func() {
		defer close(done)
		ticker := time.NewTicker(120 * time.Millisecond)
		defer ticker.Stop()
		for {
			call, cancel := context.WithTimeout(ctx, 2*time.Second)
			ack, err := admin.ChangeMembership(call, req)
			cancel()
			if err == nil {
				if ack.GetOperationId() != req.GetOperationId() || ack.GetMembership().GetJoint() {
					err = fmt.Errorf("non-final membership acknowledgement: %v", ack)
				}
				res <- err
				return
			}
			code := status.Code(err)
			if code != codes.FailedPrecondition && code != codes.DeadlineExceeded && code != codes.Unavailable {
				res <- err
				return
			}
			select {
			case <-ctx.Done():
				res <- fmt.Errorf("membership %s: %w (last %v)", req.GetOperationId(), ctx.Err(), err)
				return
			case <-ticker.C:
			}
		}
	}()
	// Sample traffic, do not generate a separate load test. Short routing
	// transitions may fail individual probes; the live quorum must still
	// confirm at least one read/write sample in this phase.
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	confirmed := 0
	for {
		r, w := s.probe(s.ctx, 0, "client_during_"+req.GetOperationId())
		if r && w {
			confirmed++
		}
		select {
		case err := <-res:
			if err != nil {
				s.t.Fatal(err)
			}
			s.r.measure("available_probes_"+req.GetOperationId(), confirmed)
			if confirmed == 0 {
				s.t.Fatalf("no client read/write confirmed during %s", req.GetOperationId())
			}
			s.r.phase("applied " + req.GetOperationId())
			return
		case <-ctx.Done():
			s.t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *localChaos) discoveryStatus(ctx context.Context) (int, string, error) {
	url := s.endpoint("cp-api", "9464/tcp", "http") + "/discovery/storage-nodes"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 32<<10))
	return resp.StatusCode, string(b), err
}

func TestChaosMembershipAndCPRestart(t *testing.T) {
	runMembershipAndCP(t, false)
}

func TestChaosCPDiskExhaustion(t *testing.T) {
	runMembershipAndCP(t, true)
}

func runMembershipAndCP(t *testing.T, disk bool) {
	slug := "membership-and-cp-restart"
	if disk {
		slug = "cp-disk-exhaustion"
	}
	var s *localChaos
	var client cp.ControlPlaneAPIClient
	var original, final *cp.GroupMembership
	var lost string
	var lostID uint64
	var checkDiscovery func(context.Context) error
	givenText := "здоровая трёхузловая группа с подтверждёнными записями"
	whenText := "заменяем недоступную реплику через learner и останавливаем Control Plane"
	thenText := "шлюз работает по сохранённой карте, а Control Plane восстанавливает новый состав до прихода heartbeat"
	if disk {
		givenText = "Control Plane с отдельным ограниченным томом и опубликованной топологией"
		whenText = "заполняем том и пытаемся сохранить изменение состава группы"
		thenText = "discovery сообщает об ошибке, кеш работает, а после освобождения места состав восстанавливается из контрольной точки"
	}
	runChaosScenario(t,
		chaosStep{givenText, func() {
			s = startLocalChaos(t, slug, 1, localOptions{learner: true, disk: disk})
			client = cp.NewControlPlaneAPIClient(s.grpcConn("cp-api", "28081/tcp"))
			original = s.cpMembership(client, func(m *cp.GroupMembership) bool { return len(m.GetMembers()) == 3 })
			lost = s.followers()[0]
			var err error
			lostID, err = strconv.ParseUint(strings.TrimPrefix(lost, "node-"), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
		}},
		chaosStep{whenText, func() {
			s.stopNodes(true, lost)
			s.requireOps(0, "follower_unavailable", true)
			if disk {
				code, _, err := s.discoveryStatus(s.ctx)
				if err != nil || code != http.StatusOK {
					t.Fatalf("baseline discovery: HTTP %d: %v", code, err)
				}
				out, err := s.execFixture(s.ctx, "disk-fixture", "dd", "if=/dev/zero", "of=/state/filled", "bs=1M", "count=8")
				if err == nil || !strings.Contains(out, "No space left on device") {
					t.Fatalf("expected ENOSPC in private 4MiB tmpfs: %q %v", out, err)
				}
				s.r.phase("dedicated CP volume full")
			}
			add := &mpb.ChangeMembershipRequest{GroupId: localChaosGroup, Region: "region-a", OperationId: "add-learner", Action: "add-learner",
				Peer: &mpb.Peer{Id: 4, NodeId: "node-4", Address: "node-4:28091", RaftAddress: "http://node-4:28191/raft"}}
			s.changeWithClientTraffic(add)
			learner := s.cpMembership(client, func(m *cp.GroupMembership) bool {
				return m.GetConfigIndex() > original.GetConfigIndex() && membershipHas(m, 4, true)
			})
			s.r.measure("learner_index", learner.GetConfigIndex())
			if disk {
				code, _, err := s.discoveryStatus(s.ctx)
				if err != nil || code != http.StatusServiceUnavailable {
					t.Fatalf("expected durable discovery to report 503: HTTP %d %v", code, err)
				}
				s.requireOps(0, "cp_persist_failed_heartbeat_alive", true)
				if out, err := s.execFixture(s.ctx, "disk-fixture", "rm", "/state/filled"); err != nil {
					t.Fatalf("free fixture volume: %v: %s", err, out)
				}
			}
			s.changeWithClientTraffic(&mpb.ChangeMembershipRequest{GroupId: localChaosGroup, Region: "region-a", OperationId: "promote-learner", Action: "promote", PeerId: 4})
			s.cpMembership(client, func(m *cp.GroupMembership) bool { return membershipHas(m, 4, false) && len(m.GetMembers()) == 4 })
			s.changeWithClientTraffic(&mpb.ChangeMembershipRequest{GroupId: localChaosGroup, Region: "region-a", OperationId: "remove-lost", Action: "remove", PeerId: lostID})
			final = s.cpMembership(client, func(m *cp.GroupMembership) bool {
				return membershipHas(m, 4, false) && !membershipHas(m, lostID, false) && len(m.GetMembers()) == 3
			})
			checkDiscovery = func(ctx context.Context) error {
				code, body, err := s.discoveryStatus(ctx)
				if err != nil {
					return err
				}
				if code != http.StatusOK || !strings.Contains(body, "node-4:28191") || strings.Contains(body, lost+":28191") {
					return fmt.Errorf("unexpected discovery after membership change: HTTP %d %s", code, body)
				}
				return nil
			}
			waitGeo(t, s.ctx, "persisted CP discovery includes the new voter, not the old voter", checkDiscovery)
			s.r.measure("applied_membership_index", final.GetConfigIndex())
			s.stopNodes(true, "cp-api")
			s.requireOps(0, "cp_stopped_cached_gateway", true)
			s.verify(0, "cp_stopped_cached_gateway")
		}},
		chaosStep{thenText, func() {
			// With no heartbeats, the SD target list can only come from the persisted applied
			// membership, not static config (which knows neither node-4 nor the removal).
			voters := []string{"node-4"}
			for _, name := range localVoters[0] {
				if name != lost {
					voters = append(voters, name)
				}
			}
			resume := s.stopNodes(false, voters...)
			start := time.Now()
			s.startService("cp-api")
			client = cp.NewControlPlaneAPIClient(s.grpcConn("cp-api", "28081/tcp"))
			waitGeo(t, s.ctx, "checkpoint available before new heartbeats", checkDiscovery)
			resume()
			s.cpMembership(client, func(m *cp.GroupMembership) bool {
				return m.GetConfigIndex() == final.GetConfigIndex() && membershipHas(m, 4, false)
			})
			s.r.measure("cp_restart_to_heartbeat_ms", time.Since(start).Milliseconds())
			s.verify(0, "cp_recovered")
			// The promoted member must take part in real traffic with the new RF3.
			old := waitCPRoute(t, s.ctx, s.statusURL+"/routes", "").Write[0].NodeID
			s.stopNodes(true, old)
			s.recover(time.Now())
			if next := waitCPRoute(t, s.ctx, s.statusURL+"/routes", old).Write[0].NodeID; next == lost {
				t.Fatal("gateway routed to removed member")
			}
		}},
	)
}
