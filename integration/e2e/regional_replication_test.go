//go:build e2e && chaos

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	replica "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestChaosReplicationDisconnect(t *testing.T) {
	var s *regionalStack
	var r *chaosReport
	var j *chaosJournal
	var count int
	runChaosScenario(t,
		chaosStep{"контрольные записи доставлены в оба региона", func() {
			r = newChaosReport(t, "replication-disconnect")
			count = 8
			if value := os.Getenv("ORACACHE_CHAOS_KEYS"); value != "" {
				n, err := strconv.Atoi(value)
				if err != nil || n < 1 || n > 128 {
					t.Fatal("ORACACHE_CHAOS_KEYS must be in [1,128]")
				}
				count = n
			}
			r.measure("queued_keys", count)
			s = newRegionalStack(t, r, regionalOptions{regions: 2})
			j = s.seed()
		}},
		chaosStep{"блокируем все маршруты к реплике, накапливаем записи и восстанавливаем связь", func() {
			s.createBacklog(j, count)
			s.setLink(true)
		}},
		chaosStep{"реплика догоняет мастер по всем подтверждённым ключам", func() {
			restored := time.Now()
			s.waitPending(0)
			s.verifyBoth(j, "recovered")
			r.measure("restore_to_reconciliation_ms", time.Since(restored).Milliseconds())
			r.phase("outbox empty; both regions match the client journal")
		}},
	)
}

func TestChaosReplicationUpstream(t *testing.T) {
	var s *regionalStack
	var r *chaosReport
	var j *chaosJournal
	var started time.Time
	const delay = 400 * time.Millisecond
	runChaosScenario(t,
		chaosStep{"контрольные записи доставлены в оба региона", func() {
			r = newChaosReport(t, "replication-upstream")
			s = newRegionalStack(t, r, regionalOptions{regions: 2})
			j = s.seed()
		}},
		chaosStep{"Toxiproxy задерживает запросы репликации, а мастер принимает новые записи", func() {
			s.delay("upstream", delay)
			started = time.Now()
			s.writeBatch(j, "delayed", 3)
		}},
		chaosStep{"очередь растёт и догоняет журнал с учётом заданной задержки", func() {
			b := j.reconcile(s.ctx, s.b, "region-b")
			r.measure("delayed_b", b)
			if b.ByCohort["delivered"].Matched != 4 || b.ByCohort["delayed"].Missing == 0 || b.Total.Unavailable+b.Total.Mismatch != 0 {
				t.Fatalf("no proven A → B delivery lag: %+v", b)
			}
			s.requireBacklog("request_delayed_pending")
			// Keep the toxic active through catch-up. Serial entry delivery must
			// take at least the injected delay; early success indicates a bypass.
			s.waitPending(0)
			s.verifyBoth(j, "delivered_under_delay")
			elapsed := time.Since(started)
			r.measure("delayed_batch_ms", elapsed.Milliseconds())
			if elapsed < 3*delay {
				t.Fatalf("three serial entries passed in %s, latency was %s per request", elapsed, delay)
			}
			s.delay("", 0)
		}},
	)
}

func TestChaosReplicationDownstream(t *testing.T) {
	var s *regionalStack
	var r *chaosReport
	var j *chaosJournal
	var started time.Time
	runChaosScenario(t,
		chaosStep{"контрольные записи доставлены в оба региона", func() {
			r = newChaosReport(t, "replication-downstream")
			s = newRegionalStack(t, r, regionalOptions{regions: 2})
			j = s.seed()
		}},
		chaosStep{"ответ реплики задерживается дольше тайм-аута отправителя", func() {
			// A polls one entry at a time with a 1s send deadline. Delaying only
			// the reply beyond that bound forces a retry after B already applied it.
			s.delay("downstream", 1500*time.Millisecond)
			started = time.Now()
			s.writeBatch(j, "ack_delayed", 1)
		}},
		chaosStep{"реплика видит запись до подтверждения, а после повтора очереди и данные сходятся", func() {
			waitGeo(t, s.ctx, "B applied the entry before A saw its ACK", func(ctx context.Context) error {
				b := j.reconcile(ctx, s.b, "region-b")
				r.measure("before_ack_b", b)
				if b.Total.Mismatch != 0 {
					t.Fatalf("B data mismatch: %+v", b.Total)
				}
				if b.Total.Matched != len(j.confirmed) {
					return fmt.Errorf("B: %+v", b.Total)
				}
				return nil
			})
			r.measure("to_visible_in_b_ms", time.Since(started).Milliseconds())
			s.waitPending(1)
			select {
			case <-s.ctx.Done():
				t.Fatal(s.ctx.Err())
			case <-time.After(1100 * time.Millisecond):
			}
			s.waitPending(1)
			r.measure("unacked_after_deadline", 1)
			r.phase("B applied the write but A still awaits an ACK after the send deadline")
			s.delay("", 0)
			s.waitPending(0)
			s.verifyBoth(j, "after_retry")
			r.measure("to_ack_and_reconciliation_ms", time.Since(started).Milliseconds())
		}},
	)
}

func (s *regionalStack) requireBacklog(metric string) {
	s.t.Helper()
	got, err := s.pending(s.ctx)
	if err != nil || got <= 0 {
		s.t.Fatalf("expected positive outbox: pending=%v error=%v", got, err)
	}
	s.r.measure(metric, got)
}

func (s *regionalStack) readerB(previous string) string {
	s.t.Helper()
	var name string
	waitGeo(s.t, s.ctx, "B local leader", func(ctx context.Context) error {
		got, err := s.b.Get(ctx, &pb.GetRequest{Key: "readiness"})
		if err != nil {
			return err
		}
		name = got.GetServedBy().GetInstance()
		if got.GetServedBy().GetRegion() != "region-b" || got.GetServedBy().GetFailover() || got.GetStatus() != pb.GetStatus_GET_STATUS_MISS ||
			name == previous || !slices.Contains(regionalNodes(1), name) {
			return fmt.Errorf("no new B read route yet: %q", name)
		}
		return nil
	})
	return name
}

func TestChaosReplicationLeaderChange(t *testing.T) {
	var s *regionalStack
	var r *chaosReport
	var j *chaosJournal
	var oldA, oldB string
	var started time.Time
	const delay = 300 * time.Millisecond
	runChaosScenario(t,
		chaosStep{"контрольные записи доставлены в оба региона", func() {
			r = newChaosReport(t, "replication-leader-change")
			s = newRegionalStack(t, r, regionalOptions{regions: 2})
			j = s.seed()
		}},
		chaosStep{"создаём очередь задержкой репликации и останавливаем лидеров обоих регионов", func() {
			oldA = waitCPRoute(t, s.ctx, s.routes, "").Write[0].NodeID
			oldB = s.readerB("")
			s.delay("upstream", delay)
			s.writeBatch(j, "in_flight", 6)
			s.requireBacklog("pending_before_election")
			started = time.Now()
			s.stopNodes(true, oldA, oldB)
		}},
		chaosStep{"новые лидеры доставляют очередь, и подтверждённые данные совпадают с журналом", func() {
			newA := waitCPRoute(t, s.ctx, s.routes, oldA).Write[0].NodeID
			newB := s.readerB(oldB)
			r.phase(fmt.Sprintf("successors %s and %s", newA, newB))
			r.measure("both_routes_after_election_ms", time.Since(started).Milliseconds())
			s.checkLinks(1, true, "upstream", delay)
			s.writeBatch(j, "after_election", 2)
			s.requireBacklog("pending_after_election")
			s.waitPending(0)
			s.verifyBoth(j, "after_election")
			r.measure("kill_to_reconciliation_ms", time.Since(started).Milliseconds())
			s.delay("", 0)
		}},
	)
}

// The outbox records immutable mutations, including a DELETE for each
// automatically trimmed revision and each successful explicit deletion.
func TestChaosReplicationVersions(t *testing.T) {
	var s *regionalStack
	var r *chaosReport
	var seed uint64
	var revs []uint64
	first := []byte("original")
	values := [][]byte{{1, 0, 255}, {2, 0, 255}, {3, 0, 255}, {4, 0, 255}}
	// Four puts, one retention deletion and two explicit deletions.
	const pendingEvents = 7
	key, removed := uuid.NewString(), uuid.NewString()
	put := func(key string, value []byte) uint64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		defer cancel()
		out, err := s.a.Put(ctx, &pb.PutRequest{Key: key, Data: value})
		if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK || out.GetRev() == 0 || out.GetServedBy().GetRegion() != "region-a" {
			t.Fatalf("versioned Put: grpc=%v status=%v", status.Code(err), out.GetStatus())
		}
		return out.Rev
	}
	remove := func(key string, rev uint64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		defer cancel()
		out, err := s.a.Delete(ctx, &pb.DeleteRequest{Key: key, Rev: rev})
		if err != nil || out.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED || out.GetServedBy().GetRegion() != "region-a" {
			t.Fatalf("Delete: grpc=%v status=%v", status.Code(err), out.GetStatus())
		}
	}

	runChaosScenario(t,
		chaosStep{"в регионе-получателе есть исходный ключ", func() {
			r = newChaosReport(t, "replication-versions")
			s = newRegionalStack(t, r, regionalOptions{regions: 2})
			seed = put(removed, first)
			s.waitPending(0)
			s.expectVersion(s.b, "region-b", removed, seed, seed, pb.GetStatus_GET_STATUS_HIT, first)
		}},
		chaosStep{"во время разрыва связи записываем четыре версии и удаляем версию и исходный ключ", func() {
			s.setLink(false)
			for _, value := range values {
				rev := put(key, value)
				if len(revs) > 0 && rev <= revs[len(revs)-1] {
					t.Fatal("version did not advance")
				}
				revs = append(revs, rev)
			}
			remove(key, revs[2])
			remove(removed, 0)
			s.waitPending(pendingEvents)
			s.expectVersion(s.b, "region-b", removed, seed, seed, pb.GetStatus_GET_STATUS_HIT, first)
			s.expectVersion(s.b, "region-b", key, 0, 0, pb.GetStatus_GET_STATUS_MISS, nil)
			s.setLink(true)
			s.waitPending(0)
		}},
		chaosStep{"после восстановления остаются нужные версии, а повторная доставка не возвращает удалённый ключ", func() {
			// Retry an old, previously valid delivery after its key has been deleted.
			// The receiver must return its current watermark and not resurrect it.
			leader := s.readerB("")
			conn, err := grpc.NewClient(s.endpoint(leader, "28091/tcp", ""), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			defer cancel()
			out, err := replica.NewReplicationServiceClient(conn).Replicate(ctx, &replica.ReplicateRequest{
				SourceRegion: "region-a", TargetRegion: "region-b", StreamId: "region-a/shard-0/replication-1",
				Entry: &replica.Entry{Id: 1, Key: removed, Mutation: replica.Mutation_MUTATION_PUT, Versions: []*replica.Version{{Rev: seed, Data: first}}},
			})
			if err != nil || out.GetAppliedId() != 1+pendingEvents {
				t.Fatalf("duplicate delivery: grpc=%v watermark=%d, want %d", status.Code(err), out.GetAppliedId(), 1+pendingEvents)
			}
			r.measure("watermark_after_duplicate", out.GetAppliedId())
			regions := []struct {
				name   string
				client pb.CacheGatewayClient
			}{{"region-a", s.a}, {"region-b", s.b}}
			for _, region := range regions {
				s.expectVersion(region.client, region.name, removed, 0, 0, pb.GetStatus_GET_STATUS_MISS, nil)
				for i, rev := range revs {
					if i == 0 || i == 2 { // dropped by retention, then explicitly deleted
						s.expectVersion(region.client, region.name, key, rev, revs[3], pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND, nil)
					} else {
						s.expectVersion(region.client, region.name, key, rev, revs[3], pb.GetStatus_GET_STATUS_HIT, values[i])
					}
				}
				s.expectVersion(region.client, region.name, key, 0, revs[3], pb.GetStatus_GET_STATUS_HIT, values[3])
			}
			remove(key, revs[3])
			s.waitPending(0)
			for _, region := range regions {
				s.expectVersion(region.client, region.name, key, 0, revs[3], pb.GetStatus_GET_STATUS_MISS, nil)
				s.expectVersion(region.client, region.name, key, revs[1], revs[3], pb.GetStatus_GET_STATUS_HIT, values[1])
				s.expectVersion(region.client, region.name, key, revs[3], revs[3], pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND, nil)
			}
			remove(key, revs[1])
			s.waitPending(0)
			for _, region := range regions {
				s.expectVersion(region.client, region.name, key, 0, revs[3], pb.GetStatus_GET_STATUS_MISS, nil)
				s.expectVersion(region.client, region.name, key, revs[1], revs[3], pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND, nil)
			}
			r.measure("retained_revisions", []uint64{})
			r.phase("retention, version delete, key delete and duplicate delivery verified")
		}},
	)
}

func (s *regionalStack) expectVersion(c pb.CacheGatewayClient, region, key string, rev, latest uint64, want pb.GetStatus, data []byte) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
	defer cancel()
	res, err := c.Get(ctx, &pb.GetRequest{Key: key, Rev: rev})
	wantRev := rev
	if rev == 0 {
		wantRev = latest
	}
	if err != nil || res.GetServedBy().GetRegion() != region || res.GetServedBy().GetFailover() ||
		res.GetStatus() != want || res.GetLatestRev() != latest || !bytes.Equal(res.GetData(), data) ||
		(want == pb.GetStatus_GET_STATUS_HIT && res.GetRev() != wantRev) {
		s.t.Fatalf("Get in %s: grpc=%v status=%v revision=%d latest=%d; want status=%v revision=%d latest=%d", region, status.Code(err), res.GetStatus(), res.GetRev(), res.GetLatestRev(), want, wantRev, latest)
	}
}
