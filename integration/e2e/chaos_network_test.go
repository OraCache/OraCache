//go:build e2e && chaos

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/google/uuid"
)

const chaosNetshootImage = "ghcr.io/nicolaka/netshoot:v0.16@sha256:147f2c4cb0aa7a741151bce2bfef71d9e1a04631636e24665ee2a5ed799feb47"

func addNetemHelpers(f *chaosFixture) {
	services := f.compose["services"].(map[string]fixtureFields)
	for _, node := range regionalNodes(1) {
		proxy := "proxy-" + node
		sidecar := "netem-" + proxy
		services[sidecar] = fixtureFields{"image": chaosNetshootImage, "pull_policy": "never", "network_mode": "service:" + proxy,
			"depends_on": []string{proxy}, "entrypoint": []string{"sleep", "3600"}, "user": "0", "read_only": true,
			"cap_drop": []string{"ALL"}, "cap_add": []string{"NET_ADMIN"}}
		f.services = append(f.services, sidecar)
	}
}

func (s *chaosStack) execFixture(ctx context.Context, service string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	command := append([]string{"exec", s.serviceID(service)}, args...)
	out, err := exec.CommandContext(ctx, "docker", command...).CombinedOutput()
	return string(out), err
}

func (s *regionalStack) writeNetworkPayloads(j *chaosJournal, label string) {
	s.t.Helper()
	for i := range 3 {
		key := uuid.NewString()
		data := bytes.Repeat([]byte{0, 255, byte(i), 7}, 2560)
		ctx, cancel := context.WithTimeout(s.ctx, 4*time.Second)
		ack, err := s.a.Put(ctx, &pb.PutRequest{Key: key, Data: data})
		cancel()
		if e := j.recordPut(key, data, label, "region-a", ack, err); e != nil || err != nil || ack.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			s.t.Fatalf("network fault Put %d: %s (%v, %v)", i, ack.GetStatus(), e, err)
		}
	}
	s.r.measure("writes", j.summary())
}

func TestChaosReplicationBandwidth(t *testing.T) {
	var s *regionalStack
	var j *chaosJournal
	const name = "slow-link"
	const rate = 1 // KB/s; a 10 KiB mutation cannot fit the sender's 1s attempt.
	runChaosScenario(t,
		chaosStep{"независимая репликация в нескольких регионах", func() {
			s = newRegionalStack(t, newChaosReport(t, "replication-bandwidth"), regionalOptions{regions: chaosRegionCount(t, 2), outbox: 100})
			j = s.baseline()
		}},
		chaosStep{"ограничиваем пропускную способность всех маршрутов одного получателя и продолжаем запись", func() {
			for _, proxy := range s.proxies[1] {
				request := fixtureFields{"name": name, "type": "bandwidth", "stream": "upstream", "toxicity": 1, "attributes": map[string]int{"rate": rate}}
				if err := s.proxyAPI(s.ctx, proxy.url+"/toxics", http.MethodPost, request, nil); err != nil {
					t.Fatal(err)
				}
				var got struct {
					Type, Stream string
					Attributes   struct{ Rate int }
				}
				if err := s.proxyAPI(s.ctx, proxy.url+"/toxics/"+name, http.MethodGet, nil, &got); err != nil || got.Type != "bandwidth" || got.Stream != "upstream" || got.Attributes.Rate != rate {
					t.Fatalf("bandwidth injection not confirmed: %+v %v", got, err)
				}
			}
			s.r.measure("bandwidth_kilobytes_per_second", rate)
			s.r.phase("bandwidth constrained on isolated B replication proxies")
			s.writeNetworkPayloads(j, "bandwidth_limited")
		}},
		chaosStep{"очередь растёт только у этого получателя и доставляется после снятия ограничения", func() {
			for i := 2; i < len(s.regions); i++ {
				s.expectJournal(j, i, "during_bandwidth_limit")
			}
			s.pendingIs(1, 3)
			start := time.Now()
			for _, proxy := range s.proxies[1] {
				if err := s.proxyAPI(s.ctx, proxy.url+"/toxics/"+name, http.MethodDelete, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			for i := range s.regions {
				s.expectJournal(j, i, "bandwidth_recovered")
			}
			s.r.measure("recovery_ms", time.Since(start).Milliseconds())
		}},
	)
}

type netemPeer struct{ sidecar, iface string }

func (s *regionalStack) netemPeers() []netemPeer {
	s.t.Helper()
	var peers []netemPeer
	for _, node := range regionalNodes(1) {
		proxy := "proxy-" + node
		container, err := s.docker.ContainerInspect(s.ctx, s.serviceID(proxy))
		if err != nil || container.NetworkSettings == nil {
			s.t.Fatalf("inspect dedicated replication proxy: %v", err)
		}
		senderIP := ""
		for name, ep := range container.NetworkSettings.Networks {
			if strings.HasSuffix(name, "_sender") {
				senderIP = ep.IPAddress
			}
		}
		sidecar := "netem-" + proxy
		raw, err := s.execFixture(s.ctx, sidecar, "ip", "-j", "address", "show")
		if err != nil {
			s.t.Fatalf("read fixture namespace addresses: %v (%s)", err, raw)
		}
		var addresses []struct {
			IfName   string                   `json:"ifname"`
			AddrInfo []struct{ Local string } `json:"addr_info"`
		}
		if err := json.Unmarshal([]byte(raw), &addresses); err != nil {
			s.t.Fatal(err)
		}
		var iface string
		for _, a := range addresses {
			for _, addr := range a.AddrInfo {
				if senderIP != "" && addr.Local == senderIP {
					iface = a.IfName
				}
			}
		}
		if !strings.HasPrefix(iface, "eth") {
			s.t.Fatalf("no container-local sender interface for %s", proxy)
		}
		peers = append(peers, netemPeer{sidecar, iface})
	}
	return peers
}

func TestChaosReplicationPacketLoss(t *testing.T) {
	var s *regionalStack
	var j *chaosJournal
	var peers []netemPeer
	runChaosScenario(t,
		chaosStep{"регионы реплицируются по отдельным маршрутам через прокси", func() {
			r := newChaosReport(t, "replication-packet-loss")
			regions := chaosRegionCount(t, 2)
			// All three helpers use the same image. Extract it once before Compose
			// starts the helpers in parallel.
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			if err := exec.CommandContext(ctx, "docker", "image", "inspect", chaosNetshootImage).Run(); err != nil {
				if out, err := exec.CommandContext(ctx, "docker", "pull", chaosNetshootImage).CombinedOutput(); err != nil {
					t.Fatalf("prepare Netshoot image: %v (%s)", err, out)
				}
			}
			s = newRegionalStack(t, r, regionalOptions{regions: regions, outbox: 100, netem: true})
			j = s.baseline()
			peers = s.netemPeers()
		}},
		chaosStep{"tc netem отбрасывает пакеты на маршрутах одного получателя, а мастер продолжает запись", func() {
			for _, p := range peers {
				if out, err := s.execFixture(s.ctx, p.sidecar, "tc", "qdisc", "replace", "dev", p.iface, "root", "netem", "loss", "100%"); err != nil {
					t.Fatalf("netem requires a Docker kernel that supports sch_netem: %v (%s)", err, out)
				}
			}
			s.r.phase("netem drops egress packets only on B's three proxy-to-sender interfaces")
			s.writeNetworkPayloads(j, "packet_loss")
		}},
		chaosStep{"счётчики потерь растут, другие реплики получают записи, а после восстановления очередь доставляется", func() {
			for i := 2; i < len(s.regions); i++ {
				s.expectJournal(j, i, "during_packet_loss")
			}
			s.pendingIs(1, 3)
			drops := regexp.MustCompile(`dropped [1-9][0-9]*`)
			waitGeo(t, s.ctx, "actual packet drop counters", func(ctx context.Context) error {
				observed := false
				for _, p := range peers {
					raw, err := s.execFixture(ctx, p.sidecar, "tc", "-s", "qdisc", "show", "dev", p.iface)
					if err != nil || !strings.Contains(raw, "loss 100%") {
						return fmt.Errorf("netem state: %v (%s)", err, raw)
					}
					s.r.measure(p.sidecar+"_qdisc", raw)
					observed = observed || drops.MatchString(raw)
				}
				if !observed {
					return fmt.Errorf("no network packet drop observed")
				}
				return nil
			})
			start := time.Now()
			for _, p := range peers {
				if out, err := s.execFixture(s.ctx, p.sidecar, "tc", "qdisc", "del", "dev", p.iface, "root"); err != nil {
					t.Fatalf("remove qdisc from fixture namespace: %v (%s)", err, out)
				}
			}
			for i := range s.regions {
				s.expectJournal(j, i, "packet_loss_recovered")
			}
			s.r.measure("recovery_ms", time.Since(start).Milliseconds())
		}},
	)
}
