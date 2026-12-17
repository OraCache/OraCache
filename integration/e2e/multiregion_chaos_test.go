//go:build e2e && chaos

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func chaosRegionCount(t *testing.T, minimum int) int {
	t.Helper()
	raw := os.Getenv("ORACACHE_CHAOS_REGIONS")
	if raw == "" {
		return 3
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < minimum || n > 12 {
		t.Fatalf("ORACACHE_CHAOS_REGIONS must be in [%d,12] for %s", minimum, t.Name())
	}
	return n
}

func (s *regionalStack) expectJournal(j *chaosJournal, i int, label string) {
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

func (s *regionalStack) baseline() *chaosJournal {
	j := &chaosJournal{}
	s.writeBatch(j, "seed", 2)
	for i := range s.regions {
		s.expectJournal(j, i, "baseline")
	}
	return j
}

func (s *regionalStack) pendingIs(i, want int) {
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
	var s *regionalStack
	var j *chaosJournal
	var resumeB, resumeC func()
	runChaosScenario(t,
		chaosStep{"как минимум три региона с подтверждёнными записями и пустыми очередями", func() {
			s = newRegionalStack(t, newChaosReport(t, "independent-slave-recovery"), regionalOptions{regions: chaosRegionCount(t, 3), outbox: 100})
			j = s.baseline()
		}},
		chaosStep{"по очереди приостанавливаем два региона-реплики и продолжаем писать в мастер", func() {
			resumeB = s.stopNodes(false, regionalNodes(1)...)
			s.writeBatch(j, "one_slave_isolated", 2)
			s.pendingIs(1, 2)
			for i := 2; i < len(s.regions); i++ {
				s.expectJournal(j, i, "single_fault_available")
			}

			resumeC = s.stopNodes(false, regionalNodes(2)...)
			s.writeBatch(j, "two_slaves_isolated", 2)
			s.pendingIs(1, 4)
			s.pendingIs(2, 2)
			s.expectJournal(j, 0, "master_available")
			for i := 3; i < len(s.regions); i++ {
				s.expectJournal(j, i, "multiple_faults_available")
			}
		}},
		chaosStep{"доступные регионы принимают записи, а отключённые по очереди догоняют журнал", func() {
			restored := time.Now()
			resumeC()
			s.expectJournal(j, 2, "first_restored")
			s.pendingIs(1, 4)
			s.r.measure("first_recovery_ms", time.Since(restored).Milliseconds())
			restored = time.Now()
			resumeB()
			s.expectJournal(j, 1, "second_restored")
			s.r.measure("second_recovery_ms", time.Since(restored).Milliseconds())
			for i := range s.regions {
				s.expectJournal(j, i, "final")
			}
		}},
	)
}

// Use the very same overflow workload as the ordinary E2E, with independent
// ACK positions, a confirmed snapshot staging window and a complete client log.
func TestChaosOutboxOverflowRecovery(t *testing.T) {
	const limit = 8
	var s *regionalStack
	var j *chaosJournal
	var receiverClients []pb.CacheGatewayClient
	var start time.Time
	var workload outboxOverflowCase
	var resume func()
	runChaosScenario(t,
		chaosStep{"в регионе-получателе есть ключ, который мастер удалит", func() {
			s = newRegionalStack(t, newChaosReport(t, "outbox-overflow"), regionalOptions{regions: chaosRegionCount(t, 2), outbox: limit})
			j = s.baseline()
			for _, node := range regionalNodes(1) {
				receiverClients = append(receiverClients, pb.NewCacheGatewayClient(s.grpcConn(node, "28091/tcp")))
			}
			const toxic = "snapshot-window"
			const snapshotLatency = 750 * time.Millisecond
			workload = outboxOverflowCase{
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
					for i := range s.regions {
						s.waitValue(i, overflowObsolete, rev, value)
						if i > 0 {
							s.pendingIs(i, 0)
						}
					}
				},
				pause: func() func() {
					s.setLink(false)
					return func() {
						for _, proxy := range s.proxies[1] {
							req := fixtureFields{"name": toxic, "type": "latency", "stream": "downstream", "attributes": map[string]int64{"latency": snapshotLatency.Milliseconds()}}
							if err := s.proxyAPI(s.ctx, proxy.url+"/toxics", http.MethodPost, req, nil); err != nil {
								t.Fatal(err)
							}
						}
						start = time.Now()
						s.setLinkWithLatency(true, "downstream", snapshotLatency)
					}
				},
				remove: s.deleteVersion,
				ackWhilePaused: func(n int, key string, rev uint64, value []byte) {
					for i := 2; i < len(s.regions); i++ {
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
					for _, proxy := range s.proxies[1] {
						if err := s.proxyAPI(s.ctx, proxy.url+"/toxics/"+toxic, http.MethodDelete, nil, nil); err != nil {
							t.Fatal(err)
						}
					}
					s.expectJournal(j, 1, "snapshot_and_catchup")
					s.waitValue(1, overflowObsolete, 0, nil)
					s.writeBatch(j, "after_recovery", 1)
					for i := range s.regions {
						s.expectJournal(j, i, "final")
						s.waitValue(i, overflowObsolete, 0, nil)
					}
				},
			}
			workload.seedValue()
		}},
		chaosStep{"прерываем репликацию и превышаем лимит очереди подтверждёнными записями", func() {
			resume = workload.overflow(limit)
		}},
		chaosStep{"отставшая реплика не выдаёт устаревшие данные и получает снимок и последующие записи", func() {
			resume()
			workload.postResume()
			s.r.measure("overflow_limit", limit)
			s.r.measure("recovery_ms", time.Since(start).Milliseconds())
		}},
	)
}

func (s *regionalStack) putVersion(key string, data []byte) uint64 {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	out, err := s.a.Put(ctx, &pb.PutRequest{Key: key, Data: data})
	if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK || out.GetRev() == 0 || out.GetServedBy().GetRegion() != "region-a" {
		s.t.Fatalf("write %s: %v %v", key, out, err)
	}
	return out.GetRev()
}

func (s *regionalStack) deleteVersion(key string) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	out, err := s.a.Delete(ctx, &pb.DeleteRequest{Key: key})
	if err != nil || out.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED || out.GetServedBy().GetRegion() != "region-a" {
		s.t.Fatalf("delete %s: %v %v", key, out, err)
	}
}

func (s *regionalStack) waitValue(i int, key string, revision uint64, data []byte) {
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
