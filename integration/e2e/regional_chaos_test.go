//go:build e2e && chaos

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestChaosRegionPause(t *testing.T)    { runRegionOutage(t, "region-pause", false, false) }
func TestChaosRegionPauseLag(t *testing.T) { runRegionOutage(t, "region-pause-lag", false, true) }
func TestChaosRegionKill(t *testing.T)     { runRegionOutage(t, "region-kill", true, false) }
func TestChaosRegionKillLag(t *testing.T)  { runRegionOutage(t, "region-kill-lag", true, true) }

func (s *regionalStack) writeBatch(j *chaosJournal, cohort string, count int) {
	s.t.Helper()
	for i := range count {
		key := uuid.NewString()
		data := []byte(fmt.Sprintf("%s:%d\x00\xff", cohort, i))
		call, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		res, err := s.a.Put(call, &pb.PutRequest{Key: key, Data: data})
		cancel()
		validation := j.recordPut(key, data, cohort, "region-a", res, err)
		s.r.measure("writes", j.summary())
		if validation != nil || err != nil || res.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
			s.t.Fatalf("Put %s #%d: validation=%v grpc=%s status=%s (not retried)", cohort, i, validation, status.Code(err), res.GetStatus())
		}
	}
}

func (s *regionalStack) seed() *chaosJournal {
	s.t.Helper()
	j := new(chaosJournal)
	s.writeBatch(j, "delivered", 4)
	start := time.Now()
	waitGeo(s.t, s.ctx, "confirmed controls in B", func(ctx context.Context) error {
		pending, err := s.pending(ctx)
		if err != nil {
			return err
		}
		if pending != 0 {
			return fmt.Errorf("leader outbox still has %.0f entries", pending)
		}
		observed := j.reconcile(ctx, s.b, "region-b")
		if observed.Total.Matched != len(j.confirmed) {
			return fmt.Errorf("control replication not ready: %+v", observed.Total)
		}
		return nil
	})
	s.verifyBoth(j, "control")
	s.r.measure("control_catchup_ms", time.Since(start).Milliseconds())
	s.r.phase("confirmed controls in A and B; leader outbox empty")
	return j
}

func (s *regionalStack) verifyBoth(j *chaosJournal, phase string) {
	s.t.Helper()
	a := j.reconcile(s.ctx, s.a, "region-a")
	b := j.reconcile(s.ctx, s.b, "region-b")
	s.r.measure(phase+"_a", a)
	s.r.measure(phase+"_b", b)
	if len(j.confirmed) == 0 || a.Total.Matched != len(j.confirmed) || b.Total.Matched != len(j.confirmed) {
		s.t.Fatalf("%s: expected %d confirmations in each region; A=%+v B=%+v", phase, len(j.confirmed), a.Total, b.Total)
	}
}

func (s *regionalStack) createBacklog(j *chaosJournal, count int) {
	s.t.Helper()
	s.setLink(false)
	s.writeBatch(j, "queued", count)
	s.waitPending(count)
	s.r.measure("outbox_during_disconnect", count)
	a := j.reconcile(s.ctx, s.a, "region-a")
	b := j.reconcile(s.ctx, s.b, "region-b")
	s.r.measure("disconnected_a", a)
	s.r.measure("disconnected_b", b)
	if a.Total.Matched != len(j.confirmed) || b.ByCohort["queued"].Missing != count || b.ByCohort["delivered"].Matched != len(j.confirmed)-count {
		s.t.Fatalf("replication fault not established: A=%+v B=%+v", a.Total, b.ByCohort)
	}
	s.r.phase("leader outbox grew; B serves controls but not queued data")
}

// No attempt is repeated, including a write whose result timed out. An RPC
// failure or a wrong-origin read is not evidence that a key is missing.
func runRegionOutage(t *testing.T, slug string, kill, lag bool) {
	t.Helper()
	var s *regionalStack
	var r *chaosReport
	var j *chaosJournal
	var resume func()
	var started, confirmedAt time.Time
	given := "контрольные записи доставлены в оба региона"
	when := "приостанавливаем регион мастера"
	then := "реплика читает доставленные данные, а после возврата мастера оба региона сходятся с журналом"
	if lag {
		given = "реплика получила контрольные записи, а у мастера есть очередь недоставленных записей"
	}
	if kill {
		when = "останавливаем все процессы региона мастера"
		then = "реплика читает доставленные данные и фиксирует недоставленные записи"
	}
	runChaosScenario(t,
		chaosStep{given, func() {
			r = newChaosReport(t, slug)
			s = newRegionalStack(t, r, regionalOptions{regions: 2})
			j = s.seed()
			if lag {
				s.createBacklog(j, 4)
			}
		}},
		chaosStep{when, func() {
			if !lag {
				// Without an artificial partition allow the real A→B race. Counting
				// only fully drained controls would hard-code a measured loss of zero.
				s.writeBatch(j, "in_flight", 4)
			}
			started = time.Now()
			resume = s.stopNodes(kill, append([]string{"gw-region-a"}, regionalNodes(0)...)...)
			confirmedAt = time.Now()
			r.measure("fault_confirmed", true)
			r.measure("injection_ms", confirmedAt.Sub(started).Milliseconds())
			if lag {
				s.setLink(true)
			}
		}},
		chaosStep{then, func() {
			s.observeB(j, "outage_start")
			call, cancel := context.WithTimeout(s.ctx, time.Second)
			_, err := s.a.Get(call, &pb.GetRequest{Key: j.confirmed[0].key})
			cancel()
			r.measure("read_a_during_fault", status.Code(err).String())
			if !expectedRegionalFailure(err) {
				t.Fatalf("expected Gateway A read outage, got %s", status.Code(err))
			}

			key := uuid.NewString()
			data := []byte("write-during-outage")
			call, cancel = context.WithTimeout(s.ctx, 4*time.Second)
			res, err := s.b.Put(call, &pb.PutRequest{Key: key, Data: data})
			cancel()
			validation := j.recordPut(key, data, "outage", "region-a", res, err)
			r.measure("writes", j.summary())
			r.measure("write_via_b_during_fault", status.Code(err).String())
			if validation != nil || !expectedRegionalFailure(err) || res.GetStatus() == pb.PutStatus_PUT_STATUS_OK {
				t.Fatalf("B must not acknowledge or silently take over writes: grpc=%s status=%s validation=%v", status.Code(err), res.GetStatus(), validation)
			}

			// Sample the survivor at both ends of a bounded observation window,
			// including the fast-fail case where all four processes were killed.
			select {
			case <-s.ctx.Done():
				t.Fatal(s.ctx.Err())
			case <-time.After(time.Second):
			}
			final := s.observeB(j, "outage_end")
			r.measure("observed_outage_ms", time.Since(confirmedAt).Milliseconds())
			if kill {
				r.measure("lost_count", final.Missing)
				r.measure("loss_fraction", float64(final.Missing)/float64(j.summary().Confirmed))
				r.phase("surviving B reconciled; no restart of the empty group")
				return
			}
			r.measure("temporarily_missing", final.Missing)
			resume()
			restored := time.Now()
			waitGeo(t, s.ctx, "A reads original confirmations", func(ctx context.Context) error {
				got := j.reconcile(ctx, s.a, "region-a")
				r.measure("resumed_a", got)
				if got.Total.Mismatch != 0 {
					t.Fatalf("A returned corrupted data: %+v", got.Total)
				}
				if got.Total.Matched != len(j.confirmed) {
					return fmt.Errorf("A: %+v", got.Total)
				}
				return nil
			})
			r.measure("read_outage_upper_ms", time.Since(started).Milliseconds())
			s.writeBatch(j, "after_resume", 1)
			r.measure("write_outage_upper_ms", time.Since(started).Milliseconds())
			s.waitPending(0)
			s.verifyBoth(j, "recovered")
			r.measure("resume_to_reconciliation_ms", time.Since(restored).Milliseconds())
			r.phase("A read/write restored; original and new writes present in both regions")
		}},
	)
}

func expectedRegionalFailure(err error) bool {
	return status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded
}

func (s *regionalStack) observeB(j *chaosJournal, phase string) chaosReadCounts {
	s.t.Helper()
	got := j.reconcile(s.ctx, s.b, "region-b")
	s.r.measure(phase+"_b", got)
	control := got.ByCohort["delivered"]
	queued := got.ByCohort["queued"]
	if control.Checked == 0 || control.Matched != control.Checked || queued.Missing != queued.Checked ||
		got.Total.Checked != len(j.confirmed) || got.Total.Unavailable != 0 || got.Total.Mismatch != 0 {
		s.t.Fatalf("invalid surviving B observation: %+v", got)
	}
	return got.Total
}
