//go:build e2e && chaos

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
)

type regionalStack struct {
	*chaosStack
	a, b    pb.CacheGatewayClient
	routes  string
	metrics map[string]string
	proxies []string
}

func newRegionalStack(t *testing.T, r *chaosReport, extra ...string) *regionalStack {
	t.Helper()
	services := []string{"cp-api", "api-gateway", "api-gateway-b", "a-1", "a-2", "a-3", "b-1", "b-2", "b-3", "proxy-1", "proxy-2", "proxy-3"}
	base := newChaosStack(t, r, []string{"../../compose.replication.yaml", "compose.regional-chaos.yaml"}, append(services, extra...)...)
	s := &regionalStack{chaosStack: base, metrics: make(map[string]string)}
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("a-%d", i)
		s.metrics[name] = s.endpoint(name, "28191/tcp", "http") + "/metrics"
		endpoint := s.endpoint(fmt.Sprintf("proxy-%d", i), "8474/tcp", "http")
		waitGeo(t, s.ctx, "proxy ready", func(ctx context.Context) error {
			return s.proxyAPI(ctx, endpoint+"/proxies", http.MethodGet, nil, nil)
		})
		upstream := fmt.Sprintf("receiver-%d:28091", i)
		proxy := map[string]any{"name": "replication", "listen": "0.0.0.0:28091", "upstream": upstream, "enabled": true}
		if err := s.proxyAPI(s.ctx, endpoint+"/proxies", http.MethodPost, proxy, nil); err != nil {
			t.Fatal(err)
		}
		s.proxies = append(s.proxies, endpoint+"/proxies/replication")
	}
	s.checkLinks(true, "", 0)
	s.routes = s.endpoint("api-gateway", "9466/tcp", "http") + "/routes"
	s.a = s.gateway("api-gateway", "region-a")
	s.b = s.gateway("api-gateway-b", "region-b")
	s.waitPending(0)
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

func (s *regionalStack) proxyAPI(ctx context.Context, url, method string, in, out any) error {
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

// All three CP-discovered destination addresses must have the intended
// fault. Verify by reading the proxy state back, not just HTTP success.
func (s *regionalStack) checkLinks(enabled bool, stream string, latency time.Duration) {
	s.t.Helper()
	for i, url := range s.proxies {
		var p struct {
			Upstream, Listen string
			Enabled          bool
			Toxics           []struct {
				Name, Type, Stream string
				Toxicity           float64
				Attributes         struct{ Latency int64 }
			}
		}
		if err := s.proxyAPI(s.ctx, url, http.MethodGet, nil, &p); err != nil {
			s.t.Fatal(err)
		}
		if p.Enabled != enabled || p.Upstream != fmt.Sprintf("receiver-%d:28091", i+1) || (p.Listen != "0.0.0.0:28091" && p.Listen != "[::]:28091") {
			s.t.Fatalf("unexpected replication proxy %d: %+v", i+1, p)
		}
		if stream == "" && len(p.Toxics) == 0 {
			continue
		}
		if stream == "" || len(p.Toxics) != 1 || p.Toxics[0].Stream != stream || p.Toxics[0].Type != "latency" ||
			p.Toxics[0].Toxicity != 1 || p.Toxics[0].Attributes.Latency != latency.Milliseconds() {
			s.t.Fatalf("proxy %d: unexpected toxics %+v", i+1, p.Toxics)
		}
	}
}

func (s *regionalStack) setLink(enabled bool) {
	s.t.Helper()
	for _, url := range s.proxies {
		if err := s.proxyAPI(s.ctx, url, http.MethodPost, map[string]bool{"enabled": enabled}, nil); err != nil {
			s.t.Fatal(err)
		}
	}
	s.checkLinks(enabled, "", 0)
	s.r.phase(fmt.Sprintf("all three replication routes enabled=%t", enabled))
}

func (s *regionalStack) delay(stream string, d time.Duration) {
	s.t.Helper()
	for _, url := range s.proxies {
		if d == 0 {
			if err := s.proxyAPI(s.ctx, url+"/toxics/lag", http.MethodDelete, nil, nil); err != nil {
				s.t.Fatal(err)
			}
			continue
		}
		toxic := map[string]any{"name": "lag", "type": "latency", "stream": stream, "attributes": map[string]int64{"latency": d.Milliseconds()}}
		if err := s.proxyAPI(s.ctx, url+"/toxics", http.MethodPost, toxic, nil); err != nil {
			s.t.Fatal(err)
		}
	}
	s.checkLinks(true, stream, d)
	if d == 0 {
		s.r.phase("latency removed on all replication routes")
		return
	}
	s.r.measure("delay_ms", d.Milliseconds())
	s.r.measure("delay_stream", stream)
	s.r.phase(fmt.Sprintf("all replication routes: %s latency %s", stream, d))
}
