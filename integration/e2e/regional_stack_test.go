//go:build e2e && chaos

package e2e

import (
	"bytes"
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
)

const chaosProxyImage = "ghcr.io/shopify/toxiproxy:2.13.0@sha256:5d3dae09bc185dcc5ff6cf43abf6062a4a720aff0c4306a471e773acdcd107aa"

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

type regionalOptions struct {
	regions  int
	outbox   int
	netem    bool
	postgres bool
	allowWAN bool
}

func regionalNodes(index int) []string {
	region := regionName(index)
	return []string{region + "-1", region + "-2", region + "-3"}
}

func regionalFixtureConfig(opts regionalOptions, configPath string) chaosFixture {
	if opts.outbox == 0 {
		opts.outbox = 10000
	}
	services := map[string]fixtureFields{}
	f := chaosFixture{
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
	for i := range opts.regions {
		region := regionName(i)
		role := "slave"
		if i == 0 {
			role = "master"
		}
		group := region + "/shard-0/replication-1"
		regions = append(regions, fixtureFields{"id": region, "role": role})
		ids := regionalNodes(i)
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
				args = append(args, fmt.Sprintf("--replication-outbox-limit=%d", opts.outbox))
				for k := 1; k < opts.regions; k++ {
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
	if opts.netem {
		addNetemHelpers(&f)
	}
	if opts.postgres {
		// The reference subscriber uses psql via exec. PostgreSQL needs no network.
		add("postgres", fixtureFields{
			"image": chaosToolboxImage, "network_mode": "none",
			"tmpfs":       []string{"/var/lib/postgresql/data:size=128m"},
			"environment": map[string]string{"POSTGRES_USER": "chaos", "POSTGRES_DB": "chaos", "POSTGRES_PASSWORD": "chaos"},
			"healthcheck": fixtureFields{
				"test":     []string{"CMD", "pg_isready", "-U", "chaos", "-d", "chaos", "-h", "127.0.0.1"},
				"interval": "1s", "timeout": "2s", "retries": 45,
			},
		})
	}
	f.config = fixtureFields{"revision": 1, "partition_count": 1, "regions": regions, "nodes": nodes, "partitions": partitions}
	return f
}

type replicationProxy struct {
	url      string
	upstream string
}

type regionalStack struct {
	*chaosStack
	a, b    pb.CacheGatewayClient
	regions []pb.CacheGatewayClient
	routes  string
	metrics map[string]string
	proxies [][]replicationProxy
	wan     bool
}

func newRegionalStack(t *testing.T, r *chaosReport, opts regionalOptions) *regionalStack {
	t.Helper()
	wan := opts.allowWAN && os.Getenv("ORACACHE_CHAOS_WAN") == "1"
	if wan && opts.regions != 3 {
		t.Fatal("WAN baseline requires exactly three regions")
	}
	r.measure("regions", opts.regions)
	dir := t.TempDir()
	f := regionalFixtureConfig(opts, filepath.Join(dir, "cp.json"))
	base := startChaosFixture(t, r, dir, f)
	s := &regionalStack{
		chaosStack: base,
		regions:    make([]pb.CacheGatewayClient, opts.regions),
		routes:     base.endpoint("gw-region-a", "9466/tcp", "http") + "/routes",
		metrics:    make(map[string]string),
		proxies:    make([][]replicationProxy, opts.regions),
		wan:        wan,
	}
	for _, node := range regionalNodes(0) {
		s.metrics[node] = s.endpoint(node, "28191/tcp", "http") + "/metrics"
	}
	wanRTT := make(map[string]int64)
	for i := 1; i < opts.regions; i++ {
		delay := s.wanDelay(i)
		for _, node := range regionalNodes(i) {
			url := s.endpoint("proxy-"+node, "8474/tcp", "http") + "/proxies"
			waitGeo(t, s.ctx, "proxy "+node, func(ctx context.Context) error {
				return s.proxyAPI(ctx, url, http.MethodGet, nil, nil)
			})
			upstream := "real-" + node + ":28091"
			req := fixtureFields{"name": "replication", "listen": "0.0.0.0:28091", "upstream": upstream, "enabled": true}
			if err := s.proxyAPI(s.ctx, url, http.MethodPost, req, nil); err != nil {
				t.Fatalf("enable route to %s: %v", node, err)
			}
			proxy := replicationProxy{url: url + "/replication", upstream: upstream}
			s.proxies[i] = append(s.proxies[i], proxy)
			if delay != 0 {
				s.addLinkDelay(proxy, "wan-upstream", "upstream", delay)
				s.addLinkDelay(proxy, "wan-downstream", "downstream", delay)
			}
		}
		s.checkLinks(i, true, "", 0)
		if delay != 0 {
			wanRTT[regionName(i)] = (2 * delay).Milliseconds()
		}
	}
	if wan {
		r.measure("wan_added_rtt_ms_by_region", wanRTT)
		r.phase("wan_baseline_verified")
	}
	for i := range s.regions {
		region := regionName(i)
		s.regions[i] = s.gateway("gw-"+region, region)
	}
	s.a, s.b = s.regions[0], s.regions[1]
	for i := 1; i < opts.regions; i++ {
		s.pendingIs(i, 0)
	}
	r.phase("ready")
	return s
}

// Validate both the gateway's current route and the source's Raft role before
// counting outbox entries. A former leader/follower can be arbitrarily stale.
func (s *regionalStack) pending(ctx context.Context) (float64, error) {
	return s.pendingTarget(ctx, "region-b")
}

func (s *regionalStack) pendingTarget(ctx context.Context, target string) (float64, error) {
	routes, err := readCPRoutes(ctx, s.http, s.routes)
	if err != nil {
		return 0, err
	}
	leader := routes.Write[0].NodeID
	endpoint, ok := s.metrics[leader]
	if !ok {
		return 0, fmt.Errorf("no region-a leader route")
	}
	role, err := chaosMetric(ctx, endpoint, "oracache_raft_is_leader", nil)
	if err != nil {
		return 0, err
	}
	if role != 1 {
		return 0, fmt.Errorf("%s is not leader", leader)
	}
	return chaosMetric(ctx, endpoint, "oracache_replication_outbox_pending", map[string]string{"target_region": target})
}

func (s *regionalStack) waitPending(want int) {
	s.t.Helper()
	waitGeo(s.t, s.ctx, fmt.Sprintf("leader outbox=%d", want), func(ctx context.Context) error {
		got, err := s.pending(ctx)
		if err != nil {
			return err
		}
		if got != float64(want) {
			return fmt.Errorf("pending=%v", got)
		}
		return nil
	})
}

func (s *chaosStack) proxyAPI(ctx context.Context, url, method string, in, out any) error {
	var body bytes.Buffer
	if in != nil {
		if err := json.NewEncoder(&body).Encode(in); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, url, &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s: %s", method, url, res.Status)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(out)
}

func (s *regionalStack) wanDelay(region int) time.Duration {
	if !s.wan {
		return 0
	}
	// The three-region WAN profile adds 20ms each way for B and 40ms for C.
	return time.Duration(region) * 20 * time.Millisecond
}

func (s *regionalStack) addLinkDelay(proxy replicationProxy, name, stream string, delay time.Duration) {
	s.t.Helper()
	toxic := fixtureFields{"name": name, "type": "latency", "stream": stream,
		"attributes": map[string]int64{"latency": delay.Milliseconds()}}
	if err := s.proxyAPI(s.ctx, proxy.url+"/toxics", http.MethodPost, toxic, nil); err != nil {
		s.t.Fatalf("add delay %q to %s: %v", name, proxy.upstream, err)
	}
}

// Verify the baseline and any temporary fault on all three proxies by reading
// the configuration back. A successful write to the proxy API is not enough.
func (s *regionalStack) checkLinks(region int, enabled bool, stream string, latency time.Duration) {
	s.t.Helper()
	for _, proxy := range s.proxies[region] {
		var p struct {
			Upstream, Listen string
			Enabled          bool
			Toxics           []struct {
				Name, Type, Stream string
				Toxicity           float64
				Attributes         struct{ Latency, Jitter int64 }
			}
		}
		if err := s.proxyAPI(s.ctx, proxy.url, http.MethodGet, nil, &p); err != nil {
			s.t.Fatal(err)
		}
		if p.Enabled != enabled || p.Upstream != proxy.upstream || (p.Listen != "0.0.0.0:28091" && p.Listen != "[::]:28091") {
			s.t.Fatalf("unexpected replication proxy %s: %+v", proxy.upstream, p)
		}
		wanDelay := s.wanDelay(region)
		var wanUp, wanDown, fault bool
		for _, toxic := range p.Toxics {
			wantStream, wantDelay, seen := stream, latency, &fault
			switch toxic.Name {
			case "wan-upstream":
				wantStream, wantDelay, seen = "upstream", wanDelay, &wanUp
			case "wan-downstream":
				wantStream, wantDelay, seen = "downstream", wanDelay, &wanDown
			}
			if *seen || wantDelay == 0 || toxic.Stream != wantStream || toxic.Type != "latency" ||
				toxic.Toxicity != 1 || toxic.Attributes.Latency != wantDelay.Milliseconds() || toxic.Attributes.Jitter != 0 {
				s.t.Fatalf("proxy %s: unexpected toxic %+v", proxy.upstream, toxic)
			}
			*seen = true
		}
		if wanUp != (wanDelay != 0) || wanDown != (wanDelay != 0) || fault != (stream != "") {
			s.t.Fatalf("proxy %s: missing expected latency configuration: %+v", proxy.upstream, p.Toxics)
		}
	}
}

func (s *regionalStack) setLink(enabled bool) {
	s.t.Helper()
	s.setLinkWithLatency(enabled, "", 0)
}

func (s *regionalStack) setLinkWithLatency(enabled bool, stream string, latency time.Duration) {
	s.t.Helper()
	for _, proxy := range s.proxies[1] {
		if err := s.proxyAPI(s.ctx, proxy.url, http.MethodPost, map[string]bool{"enabled": enabled}, nil); err != nil {
			s.t.Fatal(err)
		}
	}
	s.checkLinks(1, enabled, stream, latency)
	s.r.phase(fmt.Sprintf("all three replication routes enabled=%t", enabled))
}

func (s *regionalStack) delay(stream string, d time.Duration) {
	s.t.Helper()
	for _, proxy := range s.proxies[1] {
		if d == 0 {
			if err := s.proxyAPI(s.ctx, proxy.url+"/toxics/lag", http.MethodDelete, nil, nil); err != nil {
				s.t.Fatal(err)
			}
			continue
		}
		s.addLinkDelay(proxy, "lag", stream, d)
	}
	s.checkLinks(1, true, stream, d)
	if d == 0 {
		s.r.phase("latency removed on all replication routes")
		return
	}
	s.r.measure("delay_ms", d.Milliseconds())
	s.r.measure("delay_stream", stream)
	s.r.phase(fmt.Sprintf("all replication routes: %s latency %s", stream, d))
}
