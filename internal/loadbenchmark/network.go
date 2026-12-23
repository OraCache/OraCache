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
	ClientRTTMS int `json:"client_rtt_ms"`
	CacheRTTMS  int `json:"cache_rtt_ms"`
	DBRTTMS     int `json:"db_rtt_ms"`
}

func (n Network) valid() bool {
	for _, v := range []int{n.ClientRTTMS, n.CacheRTTMS, n.DBRTTMS} {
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
	var body io.Reader
	if value != nil {
		data, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.toxi+path, body)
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
	return s.verifyNetwork(ctx, n)
}

func (s *Service) runWithNetwork(ctx context.Context, settings Settings, ids, warmIDs []int, namespace string) (err error) {
	if s.toxi == "" {
		if settings.Network != (Network{}) {
			return errors.New("network simulation unavailable: TOXIPROXY_URL is not configured")
		}
		return s.execute(ctx, settings, ids, warmIDs, namespace)
	}
	// Cleanup must run even after a timeout/cancellation or partially applied toxic.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if resetErr := s.resetNetwork(cleanup); resetErr != nil {
			err = errors.Join(err, fmt.Errorf("network cleanup failed: %w", resetErr))
		}
	}()
	applyCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = s.applyNetwork(applyCtx, settings.Network)
	cancel()
	if err != nil {
		return fmt.Errorf("network setup failed: %w", err)
	}
	return s.execute(ctx, settings, ids, warmIDs, namespace)
}
