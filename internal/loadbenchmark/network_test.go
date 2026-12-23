package loadbenchmark

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeToxi struct {
	mu          sync.Mutex
	values      map[string]map[string]toxic
	failCleanup bool
	posted      bool
}

func (f *fakeToxi) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 3 || parts[0] != "proxies" || parts[2] != "toxics" {
		http.NotFound(w, r)
		return
	}
	proxy, ok := f.values[parts[1]]
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		out := []toxic{}
		for _, v := range proxy {
			out = append(out, v)
		}
		_ = json.NewEncoder(w).Encode(out)
	case http.MethodPost:
		var v toxic
		if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
			w.WriteHeader(400)
			return
		}
		proxy[v.Name] = v
		f.posted = true
		w.WriteHeader(201)
	case http.MethodDelete:
		if len(parts) != 4 {
			w.WriteHeader(400)
			return
		}
		if f.failCleanup && f.posted {
			w.WriteHeader(500)
			return
		}
		if _, ok := proxy[parts[3]]; !ok {
			w.WriteHeader(404)
			return
		}
		delete(proxy, parts[3])
		w.WriteHeader(204)
	default:
		w.WriteHeader(405)
	}
}
func makeFakeToxi() *fakeToxi {
	return &fakeToxi{values: map[string]map[string]toxic{"client": {}, "cache": {}, "db": {}}}
}

func TestNetworkBounds(t *testing.T) {
	for _, n := range []Network{{ClientRTTMS: -1}, {CacheRTTMS: 201}, {DBRTTMS: -1}} {
		if _, err := (Settings{Network: n}).defaults(); err == nil {
			t.Errorf("accepted %+v", n)
		}
	}
	if _, err := (Settings{Network: Network{ClientRTTMS: 0, CacheRTTMS: 1, DBRTTMS: 200}}).defaults(); err != nil {
		t.Fatal(err)
	}
}
func TestNetworkApplyAndReset(t *testing.T) {
	f := makeFakeToxi()
	admin := httptest.NewServer(f)
	defer admin.Close()
	svc, err := NewWithNetwork("http://profile:8080", "http://control:8080", admin.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n := Network{ClientRTTMS: 17, CacheRTTMS: 1, DBRTTMS: 200}
	if err := svc.applyNetwork(ctx, n); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	up, down := f.values["client"]["delay-up"], f.values["client"]["delay-down"]
	one := f.values["cache"]["delay-down"]
	zeroUp := len(f.values["cache"])
	dbUp := f.values["db"]["delay-up"]
	f.mu.Unlock()
	if up.Attributes.Latency != 8 || down.Attributes.Latency != 9 || one.Attributes.Latency != 1 || zeroUp != 1 || dbUp.Attributes.Latency != 100 {
		t.Fatalf("incorrect split: %+v %+v %+v %+v", up, down, one, dbUp)
	}
	if err := svc.applyNetwork(ctx, Network{}); err != nil {
		t.Fatal(err)
	}
	if err := svc.verifyNetwork(ctx, Network{}); err != nil {
		t.Fatal(err)
	}
}
func TestNetworkRejectsUnknownToxic(t *testing.T) {
	f := makeFakeToxi()
	f.values["cache"]["unexpected"] = toxic{Name: "unexpected"}
	admin := httptest.NewServer(f)
	defer admin.Close()
	svc, err := NewWithNetwork("http://profile:8080", "", admin.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc.applyNetwork(ctx, Network{}); err == nil {
		t.Fatal("unverified unknown toxic accepted")
	}
}
func TestNetworkCleanupFailureInvalidatesRun(t *testing.T) {
	f := makeFakeToxi()
	f.failCleanup = true
	admin := httptest.NewServer(f)
	defer admin.Close()
	target := httptest.NewServer(&fakeProfiles{cache: map[string]bool{}})
	defer target.Close()
	svc, err := NewWithNetwork(target.URL, target.URL, admin.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	settings, err := (Settings{Requests: 100, RPS: 500, Network: Network{ClientRTTMS: 3}}).defaults()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := svc.start(ctx, settings); !ok {
		t.Fatal("start rejected")
	}
	svc.Wait()
	result := svc.current()
	if result.State != "error" || len(result.Results) != 3 || !strings.Contains(result.Error, "network cleanup failed") {
		t.Fatalf("failed cleanup not visible: %+v", result)
	}
}

func TestRegionalProxyDelaysAndCleanup(t *testing.T) {
	f := makeFakeToxi()
	f.values["replication"] = map[string]toxic{}
	main := httptest.NewServer(f)
	defer main.Close()
	a := makeFakeToxi()
	a.values["replication"] = map[string]toxic{}
	slaveA := httptest.NewServer(a)
	defer slaveA.Close()
	b := makeFakeToxi()
	b.values["replication"] = map[string]toxic{}
	slaveB := httptest.NewServer(b)
	defer slaveB.Close()
	svc, err := NewWithNetwork(main.URL, main.URL, main.URL)
	if err != nil {
		t.Fatal(err)
	}
	svc.replicationProxies = map[string][]string{"region-b": {slaveA.URL, slaveB.URL}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n := Network{ClientRTTMS: 4, ReplicationRTTMS: map[string]int{"region-b": 17}}
	if err := svc.applyNetwork(ctx, n); err != nil {
		t.Fatal(err)
	}
	for _, mock := range []*fakeToxi{a, b} {
		mock.mu.Lock()
		up, down := mock.values["replication"]["delay-up"], mock.values["replication"]["delay-down"]
		mock.mu.Unlock()
		if up.Attributes.Latency != 8 || down.Attributes.Latency != 9 {
			t.Fatalf("bad split: %+v %+v", up, down)
		}
	}
	if err := svc.resetNetwork(ctx); err != nil {
		t.Fatal(err)
	}
	if err := svc.verifyNetwork(ctx, Network{}); err != nil {
		t.Fatal(err)
	}
}
