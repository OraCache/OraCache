package loadbenchmark

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Network is simulated additional TCP round-trip latency on each independent hop.
type Network struct {
	ClientRTTMS      int            `json:"client_rtt_ms"`
	CacheRTTMS       int            `json:"cache_rtt_ms"`
	DBRTTMS          int            `json:"db_rtt_ms"`
	ReplicationRTTMS map[string]int `json:"replication_rtt_ms,omitempty"`
}

func (n Network) valid() bool {
	for _, v := range []int{n.ClientRTTMS, n.CacheRTTMS, n.DBRTTMS} {
		if v < 0 || v > 200 {
			return false
		}
	}
	for _, v := range n.ReplicationRTTMS {
		if v < 0 || v > 200 {
			return false
		}
	}
	return true
}

type proxyDelay struct {
	name string
	rtt  int
}

func (n Network) delays() []proxyDelay {
	return []proxyDelay{{"client", n.ClientRTTMS}, {"cache", n.CacheRTTMS}, {"db", n.DBRTTMS}}
}

type attributes struct {
	Latency int `json:"latency"`
	Jitter  int `json:"jitter"`
}
type toxic struct {
	Name       string     `json:"name"`
	Type       string     `json:"type"`
	Stream     string     `json:"stream"`
	Toxicity   float64    `json:"toxicity"`
	Attributes attributes `json:"attributes"`
}

func (p proxyDelay) expected() []toxic {
	var out []toxic
	up, down := p.rtt/2, p.rtt-p.rtt/2
	if up > 0 {
		out = append(out, toxic{"delay-up", "latency", "upstream", 1, attributes{up, 0}})
	}
	if down > 0 {
		out = append(out, toxic{"delay-down", "latency", "downstream", 1, attributes{down, 0}})
	}
	return out
}

func (s *Service) toxicRequest(ctx context.Context, method, path string, value *toxic) ([]toxic, error) {
	return s.toxicRequestAt(ctx, s.toxi, method, path, value)
}
func (s *Service) toxicRequestAt(ctx context.Context, base, method, path string, value *toxic) ([]toxic, error) {
	var body io.Reader
	if value != nil {
		data, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if method == http.MethodDelete && res.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("Toxiproxy %s %s: HTTP %d", method, path, res.StatusCode)
	}
	if method != http.MethodGet {
		_, err := io.Copy(io.Discard, io.LimitReader(res.Body, 65536))
		return nil, err
	}
	var values []toxic
	if err := json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&values); err != nil {
		return nil, err
	}
	if values == nil {
		return nil, errors.New("invalid Toxiproxy toxic list")
	}
	return values, nil
}

func (s *Service) verifyNetwork(ctx context.Context, n Network) error {
	if err := s.replicationNetwork(ctx, n, false, false); err != nil {
		return err
	}
	for _, p := range n.delays() {
		actual, err := s.toxicRequest(ctx, http.MethodGet, "/proxies/"+p.name+"/toxics", nil)
		if err != nil {
			return fmt.Errorf("verify %s: %w", p.name, err)
		}
		expected := p.expected()
		if len(actual) != len(expected) {
			return fmt.Errorf("unexpected active toxics on %s", p.name)
		}
		for _, e := range expected {
			found := false
			for _, a := range actual {
				if a == e {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("latency verification failed on %s/%s", p.name, e.Name)
			}
		}
	}
	return nil
}

func (s *Service) resetNetwork(ctx context.Context) error {
	var errs []error
	if e := s.replicationNetwork(ctx, Network{}, true, false); e != nil {
		errs = append(errs, e)
	}
	for _, p := range (Network{}).delays() {
		for _, name := range []string{"delay-up", "delay-down"} {
			if _, err := s.toxicRequest(ctx, http.MethodDelete, "/proxies/"+p.name+"/toxics/"+name, nil); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if err := s.verifyNetwork(ctx, Network{}); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// PrepareNetwork clears known demo-only toxics before the HTTP server accepts
// requests, including leftovers from an abrupt process or VM interruption.
func (s *Service) PrepareNetwork(ctx context.Context) error {
	if s.toxi == "" {
		return nil
	}
	if err := s.resetNetwork(ctx); err != nil {
		return fmt.Errorf("prepare local network: %w", err)
	}
	return nil
}

func (s *Service) applyNetwork(ctx context.Context, n Network) error {
	if err := s.resetNetwork(ctx); err != nil {
		return fmt.Errorf("clean initial network: %w", err)
	}
	for _, p := range n.delays() {
		for _, t := range p.expected() {
			if _, err := s.toxicRequest(ctx, http.MethodPost, "/proxies/"+p.name+"/toxics", &t); err != nil {
				return fmt.Errorf("apply %s/%s: %w", p.name, t.Name, err)
			}
		}
	}
	if err := s.replicationNetwork(ctx, n, false, true); err != nil {
		return err
	}
	return s.verifyNetwork(ctx, n)
}

// NetworkCheck records a control-plane observation of every configured TCP
// proxy at a run boundary. A match verifies the expected toxic definitions,
// not physical ping or continuous stability between observations.
type NetworkCheck struct {
	Stage           string `json:"stage"`
	ObservedAt      string `json:"observed_at"`
	Status          string `json:"status"`
	VerifiedProxies int    `json:"verified_proxies,omitempty"`
	Error           string `json:"error,omitempty"`
}

func (s *Service) recordNetworkCheck(stage string, err error) {
	check := NetworkCheck{Stage: stage, ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), Status: "matched"}
	if err != nil {
		check.Status, check.Error = "failed", err.Error()
	} else {
		check.VerifiedProxies = len((Network{}).delays())
		for _, proxies := range s.replicationProxies {
			check.VerifiedProxies += len(proxies)
		}
	}
	s.mu.Lock()
	s.run.NetworkChecks = append(s.run.NetworkChecks, check)
	s.mu.Unlock()
}

func (s *Service) verifyMeasuredNetwork(ctx context.Context, stage string, n Network) error {
	if s.toxi == "" {
		return nil
	}
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err := s.verifyNetwork(bounded, n)
	s.recordNetworkCheck(stage, err)
	if err != nil {
		return fmt.Errorf("network verification failed at %s: %w", stage, err)
	}
	return nil
}

var errNetworkCleanup = errors.New("network cleanup failed")

func (s *Service) runWithNetwork(ctx context.Context, settings Settings, ids, warmIDs []int, namespace string) (err error) {
	if s.toxi == "" {
		if settings.Network.ClientRTTMS != 0 || settings.Network.CacheRTTMS != 0 || settings.Network.DBRTTMS != 0 || len(settings.Network.ReplicationRTTMS) > 0 {
			return errors.New("network simulation unavailable: TOXIPROXY_URL is not configured")
		}
		return s.executeScenario(ctx, settings, ids, warmIDs, namespace)
	}
	// Cleanup must run even after a timeout/cancellation or partially applied toxic.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		resetErr := s.resetNetwork(cleanup)
		s.recordNetworkCheck("cleared", resetErr)
		if resetErr != nil {
			err = errors.Join(err, fmt.Errorf("%w: %w", errNetworkCleanup, resetErr))
		}
	}()
	applyCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = s.applyNetwork(applyCtx, settings.Network)
	cancel()
	s.recordNetworkCheck("applied", err)
	if err != nil {
		return fmt.Errorf("network setup failed: %w", err)
	}
	if err = s.executeScenario(ctx, settings, ids, warmIDs, namespace); err != nil {
		return err
	}
	// A restart/reset between setup and cleanup must not make successful
	// HTTP responses appear to have been measured under the requested WAN.
	return s.verifyMeasuredNetwork(ctx, "before_cleanup", settings.Network)
}

func (s *Service) executeScenario(ctx context.Context, settings Settings, ids, warmIDs []int, ns string) error {
	if settings.Scenario == "replication" {
		return s.replicate(ctx, settings, ns)
	}
	if settings.Scenario == "stress" {
		return s.stress(ctx, *settings.Stress, ns)
	}
	if settings.Pulse != nil {
		return s.executePulse(ctx, settings, ids, warmIDs, ns)
	}
	return s.execute(ctx, settings, ids, warmIDs, ns)
}
func (s *Service) replicationNetwork(ctx context.Context, n Network, clear, apply bool) error {
	var errs []error
	for region, urls := range s.replicationProxies {
		for _, base := range urls {
			path := "/proxies/replication/toxics"
			expected := (proxyDelay{rtt: n.ReplicationRTTMS[region]}).expected()
			if clear {
				for _, name := range []string{"delay-up", "delay-down"} {
					if _, e := s.toxicRequestAt(ctx, base, http.MethodDelete, path+"/"+name, nil); e != nil {
						errs = append(errs, e)
					}
				}
			}
			if apply {
				for _, t := range expected {
					if _, e := s.toxicRequestAt(ctx, base, http.MethodPost, path, &t); e != nil {
						errs = append(errs, e)
					}
				}
			}
			actual, e := s.toxicRequestAt(ctx, base, http.MethodGet, path, nil)
			if e != nil {
				errs = append(errs, e)
				continue
			}
			if len(actual) != len(expected) {
				errs = append(errs, fmt.Errorf("unexpected replication toxics %s", region))
				continue
			}
			for _, t := range expected {
				found := false
				for _, a := range actual {
					if a == t {
						found = true
					}
				}
				if !found {
					errs = append(errs, fmt.Errorf("replication toxic verification failed %s", region))
				}
			}
		}
	}
	return errors.Join(errs...)
}
