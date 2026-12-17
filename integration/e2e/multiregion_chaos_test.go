//go:build e2e && chaos

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/compose-spec/compose-go/v2/cli"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const chaosProxyImage = "ghcr.io/shopify/toxiproxy:2.13.0@sha256:5d3dae09bc185dcc5ff6cf43abf6062a4a720aff0c4306a471e773acdcd107aa"

type fixtureFields map[string]any

type regionalFixture struct {
	compose  fixtureFields
	config   fixtureFields
	services []string
}

func regionName(index int) string {
	switch index {
	case 0:
		return "region-a"
	case 1:
		return "region-b"
	case 2:
		return "region-c"
	default:
		return fmt.Sprintf("region-%d", index+1)
	}
}

func multiregionFixture(count, outbox int, configPath string) regionalFixture {
	services := map[string]fixtureFields{}
	f := regionalFixture{
		compose: fixtureFields{"services": services,
			"networks": fixtureFields{"control": fixtureFields{}, "sender": fixtureFields{}, "receiver": fixtureFields{}},
			"volumes":  fixtureFields{"cp-state": fixtureFields{}},
		},
	}
	var regions, nodes, partitions []fixtureFields
	add := func(name string, service fixtureFields) {
		services[name] = service
		f.services = append(f.services, name)
	}
	app := func(command []string, nets any, ports ...string) fixtureFields {
		v := fixtureFields{"image": "${ORACACHE_CP_IMAGE}", "pull_policy": "never", "command": command, "networks": nets}
		if len(ports) > 0 {
			v["ports"] = ports
		}
		return v
	}
	cp := app([]string{"/cp-api", "--config=/fixture.json", "--listen=0.0.0.0:28081", "--metrics-listen=0.0.0.0:9464", "--membership-state=/state/membership.json"}, []string{"control", "receiver"})
	cp["volumes"] = []string{configPath + ":/fixture.json:ro", "cp-state:/state"}
	add("cp-api", cp)
	for i := range count {
		region := regionName(i)
		role := "slave"
		if i == 0 {
			role = "master"
		}
		group := region + "/shard-0/replication-1"
		regions = append(regions, fixtureFields{"id": region, "role": role})
		ids := []string{region + "-1", region + "-2", region + "-3"}
		partitions = append(partitions, fixtureFields{"partition_id": 0, "region": region, "group_id": group, "leader_node_id": ids[0], "replica_node_ids": ids})
		gw := app([]string{"/api-gateway", "--region=" + region, "--node-id=gw-" + region, "--cp-addr=cp-api:28081", "--listen=0.0.0.0:28080", "--status-listen=0.0.0.0:9466", "--poll-interval=1s"},
			[]string{"control", "receiver"}, "127.0.0.1:0:28080", "127.0.0.1:0:9466")
		gw["depends_on"] = []string{"cp-api"}
		add("gw-"+region, gw)
		for j, id := range ids {
			nodes = append(nodes, fixtureFields{"id": id, "region": region, "address": id + ":28091", "raft_address": "http://" + id + ":28191/raft"})
			args := []string{"/storage-node", "--cp-addr=cp-api:28081", "--heartbeat-interval=1s", "--grpc-listen=0.0.0.0:28091",
				"--raft-listen=0.0.0.0:28191", "--region=" + region, "--group-id=" + group, "--node-id=" + id, fmt.Sprintf("--peer-id=%d", j+1), "--ttl=15m"}
			for k, peer := range ids {
				args = append(args, fmt.Sprintf("--peer=%d,%s,%s:28091,http://%s:28191/raft", k+1, peer, peer, peer))
			}
			var nets any = fixtureFields{"receiver": fixtureFields{"aliases": []string{"real-" + id}}}
			if i == 0 {
				nets = []string{"control", "sender"}
				args = append(args, fmt.Sprintf("--replication-outbox-limit=%d", outbox))
				for k := 1; k < count; k++ {
					args = append(args, "--replication-target-region="+regionName(k))
				}
			} else {
				args = append(args, "--replication-source-region=region-a", "--replication-source-group=region-a/shard-0/replication-1")
				add("proxy-"+id, fixtureFields{"image": chaosProxyImage, "ports": []string{"127.0.0.1:0:8474"},
					"networks": fixtureFields{"receiver": fixtureFields{}, "sender": fixtureFields{"aliases": []string{id}}}})
			}
			port := []string{"127.0.0.1:0:28091"}
			if i == 0 {
				port = []string{"127.0.0.1:0:28191"}
			}
			v := app(args, nets, port...)
			v["depends_on"] = []string{"cp-api"}
			add(id, v)
		}
	}
	f.config = fixtureFields{"revision": 1, "partition_count": 1, "regions": regions, "nodes": nodes, "partitions": partitions}
	return f
}

func writeFixture(t *testing.T, path string, body any) {
	t.Helper()
	data, err := json.MarshalIndent(body, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestChaosFixtureConfiguration(t *testing.T) {
	for _, n := range []int{3, 4, 8, 12} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			dir := t.TempDir()
			f := multiregionFixture(n, 8, filepath.Join(dir, "cp.json"))
			writeFixture(t, filepath.Join(dir, "compose.json"), f.compose)
			options, err := cli.NewProjectOptions([]string{filepath.Join(dir, "compose.json")}, cli.WithName("fixture-validation"),
				cli.WithEnv([]string{"ORACACHE_CP_IMAGE=oracache-cp:fixture"}))
			if err != nil {
				t.Fatal(err)
			}
			model, err := options.LoadProject(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if len(model.Services) != 1+4*n+3*(n-1) || len(f.config["regions"].([]fixtureFields)) != n {
				t.Fatalf("unexpected fixture: %d services", len(model.Services))
			}
			last := regionName(n-1) + "-3"
			_, receiverAttached := model.Services[last].Networks["receiver"]
			_, sourceBypass := model.Services["region-a-1"].Networks["receiver"]
			if len(model.Services[last].Networks) != 1 || !receiverAttached || sourceBypass || model.Services[last].Networks["receiver"].Aliases[0] != "real-"+last || model.Services["proxy-"+last].Networks["sender"].Aliases[0] != last {
				t.Fatal("proxy must be the only destination reachable at the advertised name on sender")
			}
		})
	}
}

type multiRegionChaos struct {
	*regionalStack
	regions map[int]pb.CacheGatewayClient
	links   map[int][]string
	count   int
}

func newMultiRegionChaos(t *testing.T, slug string, outbox int) *multiRegionChaos {
	t.Helper()
	return startMultiRegionChaos(t, slug, outbox, false)
}

func startMultiRegionChaos(t *testing.T, slug string, outbox int, netem bool) *multiRegionChaos {
	t.Helper()
	r := newChaosReport(t, slug)
	count := 3
	if raw := os.Getenv("ORACACHE_CHAOS_REGIONS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 3 || n > 12 {
			t.Fatal("ORACACHE_CHAOS_REGIONS must be in [3,12]")
		}
		count = n
	}
	r.measure("regions", count)
	dir := t.TempDir()
	cpPath := filepath.Join(dir, "cp.json")
	composePath := filepath.Join(dir, "compose.json")
	f := multiregionFixture(count, outbox, cpPath)
	if netem {
		addNetemHelpers(&f)
	}
	writeFixture(t, cpPath, f.config)
	// cp-api runs as UID 65532 inside the image. Only the synthetic CP
	// fixture needs to be readable by a different uid on Linux bind mounts.
	if err := os.Chmod(cpPath, 0644); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, composePath, f.compose)
	base := newChaosStack(t, r, []string{composePath}, f.services...)
	wire := &regionalStack{chaosStack: base, metrics: map[string]string{}, routes: base.endpoint("gw-region-a", "9466/tcp", "http") + "/routes"}
	s := &multiRegionChaos{regionalStack: wire, count: count, regions: make(map[int]pb.CacheGatewayClient), links: make(map[int][]string)}
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("region-a-%d", i)
		s.metrics[name] = s.endpoint(name, "28191/tcp", "http") + "/metrics"
	}
	for i := 1; i < count; i++ {
		for j := 1; j <= 3; j++ {
			peer := fmt.Sprintf("%s-%d", regionName(i), j)
			url := s.endpoint("proxy-"+peer, "8474/tcp", "http") + "/proxies"
			waitGeo(t, s.ctx, "proxy "+peer, func(ctx context.Context) error { return s.proxyAPI(ctx, url, http.MethodGet, nil, nil) })
			req := fixtureFields{"name": "replication", "listen": "0.0.0.0:28091", "upstream": "real-" + peer + ":28091", "enabled": true}
			if err := s.proxyAPI(s.ctx, url, http.MethodPost, req, nil); err != nil {
				t.Fatalf("enable route to %s: %v", peer, err)
			}
			s.links[i] = append(s.links[i], url+"/replication")
		}
	}
	for i := range count {
		s.regions[i] = s.gateway("gw-"+regionName(i), regionName(i))
	}
	s.a = s.regions[0]
	r.phase("ready")
	return s
}

func (s *multiRegionChaos) link(i int, enabled bool) {
	s.t.Helper()
	for _, url := range s.links[i] {
		if err := s.proxyAPI(s.ctx, url, http.MethodPost, map[string]bool{"enabled": enabled}, nil); err != nil {
			s.t.Fatal(err)
		}
		var got struct {
			Enabled  bool
			Upstream string
		}
		if err := s.proxyAPI(s.ctx, url, http.MethodGet, nil, &got); err != nil || got.Enabled != enabled || got.Upstream == "" {
			s.t.Fatalf("unexpected proxy state in %s: %+v (%v)", regionName(i), got, err)
		}
	}
	s.r.phase(fmt.Sprintf("links %s enabled=%t", regionName(i), enabled))
}

func (s *multiRegionChaos) expectJournal(j *chaosJournal, i int, label string) {
	s.t.Helper()
	region := regionName(i)
	waitGeo(s.t, s.ctx, label+" "+region, func(ctx context.Context) error {
		got := j.reconcile(ctx, s.regions[i], region)
		s.r.measure(label+"_"+region, got)
		if got.Total.Matched != len(j.confirmed) {
			return fmt.Errorf("%s matched %d/%d (%+v)", region, got.Total.Matched, len(j.confirmed), got.Total)
		}
		if i > 0 {
			n, err := s.pendingTarget(ctx, region)
			if err != nil || n != 0 {
				return fmt.Errorf("pending %s: %v (%v)", region, n, err)
			}
		}
		return nil
	})
}

func (s *multiRegionChaos) baseline() *chaosJournal {
	j := &chaosJournal{}
	s.writeBatch(j, "seed", 2)
	for i := range s.count {
		s.expectJournal(j, i, "baseline")
	}
	return j
}

func (s *multiRegionChaos) pendingIs(i, want int) {
	s.t.Helper()
	region := regionName(i)
	waitGeo(s.t, s.ctx, fmt.Sprintf("%s pending=%d", region, want), func(ctx context.Context) error {
		n, err := s.pendingTarget(ctx, region)
		if err != nil {
			return err
		}
		s.r.measure("pending_"+region, n)
		if n != float64(want) {
			return fmt.Errorf("pending %s=%v", region, n)
		}
		return nil
	})
}

func TestChaosIndependentSlaveRecovery(t *testing.T) {
	s := newMultiRegionChaos(t, "independent-slave-recovery", 100)
	j := s.baseline()
	resumeB := s.stopNodes(false, "region-b-1", "region-b-2", "region-b-3")
	s.writeBatch(j, "one_slave_isolated", 2)
	s.pendingIs(1, 2)
	for i := 2; i < s.count; i++ {
		s.expectJournal(j, i, "single_fault_available")
	}

	resumeC := s.stopNodes(false, "region-c-1", "region-c-2", "region-c-3")
	s.writeBatch(j, "two_slaves_isolated", 2)
	s.pendingIs(1, 4)
	s.pendingIs(2, 2)
	s.expectJournal(j, 0, "master_available")
	for i := 3; i < s.count; i++ {
		s.expectJournal(j, i, "multiple_faults_available")
	}

	restored := time.Now()
	resumeC()
	s.expectJournal(j, 2, "first_restored")
	s.pendingIs(1, 4)
	s.r.measure("first_recovery_ms", time.Since(restored).Milliseconds())
	restored = time.Now()
	resumeB()
	s.expectJournal(j, 1, "second_restored")
	s.r.measure("second_recovery_ms", time.Since(restored).Milliseconds())
	for i := range s.count {
		s.expectJournal(j, i, "final")
	}
}

// Use the very same overflow workload as the ordinary E2E, with independent
// ACK positions, a confirmed snapshot staging window and a complete client log.
func TestChaosOutboxOverflowRecovery(t *testing.T) {
	const limit = 8
	s := newMultiRegionChaos(t, "outbox-overflow", limit)
	j := s.baseline()
	var receiverClients []pb.CacheGatewayClient
	for i := 1; i <= 3; i++ {
		receiverClients = append(receiverClients, pb.NewCacheGatewayClient(s.grpcConn(fmt.Sprintf("region-b-%d", i), "28091/tcp")))
	}
	var start time.Time
	const toxic = "snapshot-window"
	exerciseOutboxOverflow(limit, outboxOverflowCase{
		put: func(key string, value []byte) uint64 {
			if key == overflowObsolete {
				return s.putVersion(key, value)
			}
			call, cancel := context.WithTimeout(s.ctx, 4*time.Second)
			defer cancel()
			ack, err := s.a.Put(call, &pb.PutRequest{Key: key, Data: value})
			if e := j.recordPut(key, value, "overflow", "region-a", ack, err); e != nil || err != nil || ack.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
				t.Fatalf("overflow Put %s: %v %v %v", key, ack, err, e)
			}
			return ack.GetRev()
		},
		seed: func(rev uint64, value []byte) {
			for i := range s.count {
				s.waitValue(i, overflowObsolete, rev, value)
				if i > 0 {
					s.pendingIs(i, 0)
				}
			}
		},
		pause: func() func() {
			s.link(1, false)
			return func() {
				for _, url := range s.links[1] {
					req := fixtureFields{"name": toxic, "type": "latency", "stream": "downstream", "attributes": map[string]int{"latency": 750}}
					if err := s.proxyAPI(s.ctx, url+"/toxics", http.MethodPost, req, nil); err != nil {
						t.Fatal(err)
					}
				}
				start = time.Now()
				s.link(1, true)
			}
		},
		remove: s.deleteVersion,
		ackWhilePaused: func(n int, key string, rev uint64, value []byte) {
			for i := 2; i < s.count; i++ {
				s.waitValue(i, key, rev, value)
				s.pendingIs(i, 0)
			}
		},
		overflowed: func() {
			s.pendingIs(1, limit+2)
			waitGeo(t, s.ctx, "lagging gateway falls back to master during snapshot gap", func(ctx context.Context) error {
				res, err := s.regions[1].Get(ctx, &pb.GetRequest{Key: overflowObsolete})
				if err != nil {
					return err
				}
				if res.GetServedBy().GetRegion() != "region-a" || res.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
					return fmt.Errorf("expected deleted key from master, got %s in %s", res.GetStatus(), res.GetServedBy().GetRegion())
				}
				return nil
			})
			s.r.phase("bounded backlog exceeded; master and available replicas kept processing writes")
		},
		postResume: func() {
			waitGeo(t, s.ctx, "read rejected by region B explicitly during snapshot import", func(ctx context.Context) error {
				for _, api := range receiverClients {
					call, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
					_, err := api.Get(call, &pb.GetRequest{Key: overflowObsolete})
					cancel()
					if status.Code(err) == codes.Unavailable && strings.Contains(status.Convert(err).Message(), "installing a replication snapshot") {
						return nil
					}
				}
				return fmt.Errorf("receiver did not yet report a snapshot import")
			})
			s.r.phase("snapshot BEGIN applied in receiver")
			s.writeBatch(j, "after_snapshot_pin", 1)
			for _, url := range s.links[1] {
				if err := s.proxyAPI(s.ctx, url+"/toxics/"+toxic, http.MethodDelete, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			s.expectJournal(j, 1, "snapshot_and_catchup")
			s.waitValue(1, overflowObsolete, 0, nil)
			s.writeBatch(j, "after_recovery", 1)
			for i := range s.count {
				s.expectJournal(j, i, "final")
				s.waitValue(i, overflowObsolete, 0, nil)
			}
		},
	})
	s.r.measure("overflow_limit", limit)
	s.r.measure("recovery_ms", time.Since(start).Milliseconds())
}

func (s *multiRegionChaos) putVersion(key string, data []byte) uint64 {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	out, err := s.a.Put(ctx, &pb.PutRequest{Key: key, Data: data})
	if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK || out.GetRev() == 0 || out.GetServedBy().GetRegion() != "region-a" {
		s.t.Fatalf("write %s: %v %v", key, out, err)
	}
	return out.GetRev()
}

func (s *multiRegionChaos) deleteVersion(key string) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	out, err := s.a.Delete(ctx, &pb.DeleteRequest{Key: key})
	if err != nil || out.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED || out.GetServedBy().GetRegion() != "region-a" {
		s.t.Fatalf("delete %s: %v %v", key, out, err)
	}
}

func (s *multiRegionChaos) waitValue(i int, key string, revision uint64, data []byte) {
	s.t.Helper()
	region := regionName(i)
	waitGeo(s.t, s.ctx, region+" value "+key, func(ctx context.Context) error {
		res, err := s.regions[i].Get(ctx, &pb.GetRequest{Key: key, Hints: &pb.RoutingHints{LocalOnly: true, PreferRegion: region}})
		if err != nil {
			return err
		}
		want := pb.GetStatus_GET_STATUS_HIT
		if revision == 0 {
			want = pb.GetStatus_GET_STATUS_MISS
		}
		if res.GetServedBy().GetRegion() != region || res.GetServedBy().GetFailover() || res.GetStatus() != want ||
			res.GetRev() != revision || res.GetLatestRev() != revision || !bytes.Equal(res.GetData(), data) {
			return fmt.Errorf("want %s revision %d locally in %s; got %s revision %d in %s", want, revision, region, res.GetStatus(), res.GetRev(), res.GetServedBy().GetRegion())
		}
		return nil
	})
}
