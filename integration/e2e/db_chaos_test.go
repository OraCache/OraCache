//go:build e2e && chaos

package e2e

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Reference app and subscriber only. PostgreSQL commits both changes and the
// corresponding outbox rows atomically. No production CDC adapter is assumed.
const profilesDDL = `
CREATE TABLE profiles (label text PRIMARY KEY, city text NOT NULL);
CREATE TABLE changes (
  profile text PRIMARY KEY REFERENCES profiles(label),
  state text NOT NULL DEFAULT 'queued'
);
CREATE FUNCTION enqueue() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO changes(profile) VALUES (NEW.label);
  RETURN NEW;
END $$;
CREATE TRIGGER city_change AFTER UPDATE OF city ON profiles
FOR EACH ROW WHEN (OLD.city IS DISTINCT FROM NEW.city) EXECUTE FUNCTION enqueue();
INSERT INTO profiles VALUES ('control', 'north'), ('target', 'south');`

func TestChaosDBNotificationLoss(t *testing.T) {
	runDBNotification(t, "db-notification-loss", false)
}

func TestChaosDBNotificationDelay(t *testing.T) {
	runDBNotification(t, "db-notification-delay", true)
}

func runDBNotification(t *testing.T, slug string, delayed bool) {
	var r *chaosReport
	var s *regionalStack
	var db profileSource
	var regions []profileRegion
	var sample func()
	var committed time.Time
	const eventLog = "SELECT profile || '=' || state FROM changes ORDER BY profile"
	profiles := []string{"target", "control"}
	before := map[string]string{}
	initialRev := map[string]uint64{}
	stats := map[string]*freshness{}
	whenText := "фиксируем изменение в PostgreSQL, теряем одно уведомление и доставляем другое"
	thenText := "обновляется только профиль, для которого доставлено уведомление"
	if delayed {
		whenText = "фиксируем изменение в PostgreSQL, задерживаем одно уведомление и доставляем другое"
		thenText = "после доставки задержанного уведомления оба региона читают актуальные данные PostgreSQL"
	}
	runChaosScenario(t,
		chaosStep{"оба профиля загружены из PostgreSQL и доступны в кеше обоих регионов", func() {
			r = newChaosReport(t, slug)
			s = newRegionalStack(t, r, regionalOptions{regions: 2, postgres: true})
			pg, err := s.stack.ServiceContainer(s.ctx, "postgres")
			if err != nil {
				t.Fatal(err)
			}
			info, err := pg.Inspect(s.ctx)
			if err != nil {
				t.Fatal(err)
			}
			r.measure("postgres_image", info.Image)
			r.measure("subscriber", "reference-postgres-outbox")
			db = profileSource{container: pg.GetContainerID(), prefix: uuid.NewString()}
			db.sql(s.ctx, t, profilesDDL)

			regions = []profileRegion{{"region-a", s.a}, {"region-b", s.b}}
			for _, name := range profiles {
				before[name] = db.city(s.ctx, t, name)
				var warm freshness
				if db.read(s.ctx, t, regions[0], name, &warm) != before[name] || warm.Refills != 1 {
					t.Fatal("profile was not loaded from PostgreSQL")
				}
				initialRev[name] = warm.RefillRev
			}
			s.waitPending(0)
			for _, region := range regions {
				for _, name := range profiles {
					var warm freshness
					if db.read(s.ctx, t, region, name, &warm) != before[name] || warm.LastCacheRev != initialRev[name] {
						t.Fatalf("%s: expected both original profiles in local cache", region.name)
					}
				}
			}
			r.phase("initial-profiles-verified")
		}},
		chaosStep{whenText, func() {
			db.sql(s.ctx, t, "BEGIN; UPDATE profiles SET city = city || '-new'; COMMIT;")
			committed = time.Now()
			r.phase("db-commit-acknowledged")
			if db.sql(s.ctx, t, eventLog) != "control=queued\ntarget=queued" {
				t.Fatal("expected exactly two committed notifications")
			}
			current := map[string]string{}
			for _, name := range profiles {
				current[name] = db.city(s.ctx, t, name)
				if current[name] == before[name] {
					t.Fatal("profile update not visible in PostgreSQL")
				}
			}
			fault := "dropped"
			statement := "UPDATE changes SET state='dropped' WHERE profile='target' AND state='queued' RETURNING profile"
			if delayed {
				fault = "held"
				statement = "UPDATE changes SET state='held' WHERE profile='target' AND state='queued' RETURNING profile"
			}
			if db.sql(s.ctx, t, statement) != "target" {
				t.Fatal("target notification fault was not applied")
			}
			r.phase("target-event-" + fault)
			r.measure("profiles", stats)
			for _, region := range regions {
				for _, name := range profiles {
					stats[region.name+"/"+name] = &freshness{}
				}
			}
			sample = func() {
				t.Helper()
				for _, region := range regions {
					for _, name := range profiles {
						f := stats[region.name+"/"+name]
						value := db.read(s.ctx, t, region, name, f)
						if value != before[name] && value != current[name] {
							t.Fatalf("%s: unexpected profile content", region.name)
						}
						f.observe(time.Since(committed), value == current[name])
					}
				}
			}
			// Observe both profiles after the commit and before either invalidation.
			sample()
			db.consume(s.ctx, t, s.a, "control")
			s.waitPending(0)
			if db.sql(s.ctx, t, eventLog) != "control=delivered\ntarget="+fault {
				t.Fatal("control delivery or injected event fault not confirmed")
			}
			r.measure("fault_confirmed", true)
			r.phase("control-event-delivered")
		}},
		chaosStep{thenText, func() {
			const period = 200 * time.Millisecond
			const samples = 6
			r.measure("sample_period_ms", period.Milliseconds())
			observe := func() {
				t.Helper()
				ticker := time.NewTicker(period)
				defer ticker.Stop()
				for range samples {
					select {
					case <-ticker.C:
						sample()
					case <-s.ctx.Done():
						t.Fatal(s.ctx.Err())
					}
				}
			}
			observe()
			for _, region := range regions {
				probe := stats[region.name+"/target"]
				stillOld := probe.Stale == probe.Responses && probe.Misses == 0 && probe.LastCacheRev == initialRev["target"]
				if !stillOld || !stats[region.name+"/control"].Recovered {
					t.Fatalf("%s: fault did not isolate the target from normal invalidation", region.name)
				}
			}
			if delayed {
				if db.sql(s.ctx, t, "UPDATE changes SET state='queued' WHERE state='held' RETURNING profile") != "target" {
					t.Fatal("target notification not released")
				}
				r.measure("release_after_ms", time.Since(committed).Milliseconds())
				r.phase("target-event-released")
				db.consume(s.ctx, t, s.a, "target")
				s.waitPending(0)
				if db.sql(s.ctx, t, eventLog) != "control=delivered\ntarget=delivered" {
					t.Fatal("late notification not acknowledged")
				}
				r.phase("target-event-delivered")
				observe()
			}
			s.waitPending(0)
			for _, name := range profiles {
				a, b := stats["region-a/"+name], stats["region-b/"+name]
				if name == "target" && !delayed {
					continue
				}
				rev := max(a.RefillRev, b.RefillRev)
				freshHits := a.Recovered && b.Recovered && a.LastCacheRev == rev && b.LastCacheRev == rev
				if !freshHits || a.Refills+b.Refills != 1 || rev <= initialRev[name] {
					t.Fatal("expected one new revision and stable fresh cache hits in both regions")
				}
			}
			r.measure("observed_ms", time.Since(committed).Milliseconds())
			r.phase("freshness-verified")
		}},
	)
}

type profileSource struct{ container, prefix string }
type profileRegion struct {
	name string
	api  pb.CacheGatewayClient
}

// No host database, published port or SQL built from keys/payloads.
func (db profileSource) sql(ctx context.Context, t *testing.T, statement string) string {
	t.Helper()
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(call, "docker", "exec", db.container, "psql",
		"-XqAt", "-U", "chaos", "-d", "chaos", "-v", "ON_ERROR_STOP=1", "-c", statement).Output()
	if err != nil {
		t.Fatalf("PostgreSQL command: %v", err)
	}
	return strings.TrimSpace(string(out))
}

func (db profileSource) city(ctx context.Context, t *testing.T, name string) string {
	t.Helper()
	statement := "SELECT city FROM profiles WHERE label='control'"
	if name == "target" {
		statement = "SELECT city FROM profiles WHERE label='target'"
	}
	city := db.sql(ctx, t, statement)
	if city == "" {
		t.Fatal("missing source profile")
	}
	return city
}

// Drain only queued notifications. A successful Delete, not dequeue, marks delivery.
func (db profileSource) consume(ctx context.Context, t *testing.T, api pb.CacheGatewayClient, expected string) {
	t.Helper()
	name := db.sql(ctx, t, "UPDATE changes SET state='sending' WHERE state='queued' RETURNING profile")
	if name != expected {
		t.Fatal("subscriber received the wrong notification set")
	}
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := api.Delete(call, &pb.DeleteRequest{Key: db.prefix + name})
	if err != nil || res.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED || res.GetServedBy().GetRegion() != "region-a" {
		t.Fatalf("invalidation not acknowledged: RPC=%s status=%s", status.Code(err), res.GetStatus())
	}
	if db.sql(ctx, t, "UPDATE changes SET state='delivered' WHERE state='sending' RETURNING profile") != name {
		t.Fatal("event acknowledgement missing")
	}
}

type freshness struct {
	LastCacheRev  uint64  `json:"last_cache_rev"`
	RefillRev     uint64  `json:"refill_rev,omitempty"`
	Responses     int     `json:"responses"`
	Stale         int     `json:"stale"`
	StaleFraction float64 `json:"stale_fraction"`
	Misses        int     `json:"cache_misses"`
	Errors        int     `json:"errors"`
	DBReads       int     `json:"app_db_reads"`
	Refills       int     `json:"refills"`
	Recovered     bool    `json:"recovered"`
	StableAfterMS *int64  `json:"stable_after_ms"`
	ObservedMS    int64   `json:"observed_ms"`
	streak        int
	start         int64
}

func (f *freshness) observe(elapsed time.Duration, fresh bool) {
	f.Responses++
	f.ObservedMS = elapsed.Milliseconds()
	if fresh {
		if f.streak == 0 {
			f.start = f.ObservedMS
		}
		f.streak++
	} else {
		f.Stale++
		f.streak = 0
		f.StableAfterMS = nil
	}
	f.StaleFraction = float64(f.Stale) / float64(f.Responses)
	f.Recovered = f.streak >= 3
	if f.Recovered {
		f.StableAfterMS = &f.start
	}
}

func TestChaosReportFreshnessWindow(t *testing.T) {
	var f freshness
	f.observe(time.Second, false)
	f.observe(2*time.Second, true)
	f.observe(3*time.Second, true)
	if f.Recovered || f.StableAfterMS != nil {
		t.Fatal("two fresh responses cannot prove recovery")
	}
	f.observe(4*time.Second, true)
	if f.StableAfterMS == nil || *f.StableAfterMS != 2000 || !f.Recovered || f.Responses != 4 || f.StaleFraction != 0.25 {
		t.Fatalf("wrong recovery window or stale fraction: %+v", f)
	}
	f.observe(5*time.Second, false)
	if f.Recovered || f.StableAfterMS != nil || f.Stale != 2 {
		t.Fatal("stale response must revoke the earlier recovery observation")
	}
}

func (db profileSource) read(ctx context.Context, t *testing.T, site profileRegion, name string, f *freshness) string {
	t.Helper()
	ok := false
	defer func() {
		if !ok {
			f.Errors++
		}
	}()
	key := db.prefix + name
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := site.api.Get(call, &pb.GetRequest{Key: key, Hints: &pb.RoutingHints{PreferRegion: site.name, LocalOnly: true}})
	if err != nil || res.GetServedBy().GetRegion() != site.name || res.GetServedBy().GetFailover() {
		t.Fatalf("%s: local read failed: RPC=%s", site.name, status.Code(err))
	}
	f.LastCacheRev = res.GetRev()
	var p pb.Profile
	switch res.GetStatus() {
	case pb.GetStatus_GET_STATUS_HIT:
		if res.GetRev() == 0 || res.GetRev() != res.GetLatestRev() || proto.Unmarshal(res.GetData(), &p) != nil {
			t.Fatalf("%s: bad profile or revision", site.name)
		}
	case pb.GetStatus_GET_STATUS_MISS:
		f.Misses++
		f.DBReads++
		p.City = db.city(ctx, t, name)
		payload, err := proto.Marshal(&p)
		if err != nil {
			t.Fatal(err)
		}
		write, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		put, err := site.api.Put(write, &pb.PutRequest{Key: key, Data: payload, ExpectedRev: proto.Uint64(res.GetLatestRev())})
		if err != nil || put.GetServedBy().GetRegion() != "region-a" || put.GetRev() == 0 {
			t.Fatalf("%s: cache-aside fill failed: RPC=%s", site.name, status.Code(err))
		}
		switch put.GetStatus() {
		case pb.PutStatus_PUT_STATUS_OK:
			f.Refills++
			f.RefillRev = put.GetRev()
		case pb.PutStatus_PUT_STATUS_CONFLICT:
			// A was refilled before the new value reached B.
		default:
			t.Fatalf("%s: unexpected refill status %s", site.name, put.GetStatus())
		}
	default:
		t.Fatalf("%s: unexpected local status %s", site.name, res.GetStatus())
	}
	ok = true
	return p.GetCity()
}

// Deliver IDs [newer, older, newer] for the SAME profile. The reference
// subscriber invalidates by key, never writes event payloads into the cache.
func TestChaosDBNotificationDuplicateReorder(t *testing.T) {
	const name = "target"
	var r *chaosReport
	var s *regionalStack
	var db profileSource
	var regions []profileRegion
	var seed, current string
	var start time.Time
	runChaosScenario(t,
		chaosStep{"исходный профиль загружен из PostgreSQL и доступен в кеше обоих регионов", func() {
			r = newChaosReport(t, "db-notification-duplicate-reorder")
			s = newRegionalStack(t, r, regionalOptions{regions: 2, postgres: true})
			db = profileSource{container: s.serviceID("postgres"), prefix: uuid.NewString()}
			db.sql(s.ctx, t, profilesDDL)
			db.sql(s.ctx, t, "ALTER TABLE changes DROP CONSTRAINT changes_pkey; ALTER TABLE changes ADD COLUMN id bigserial PRIMARY KEY;")
			regions = []profileRegion{{"region-a", s.a}, {"region-b", s.b}}
			seed = db.city(s.ctx, t, name)
			warm := freshness{}
			if db.read(s.ctx, t, regions[0], name, &warm) != seed || warm.Refills != 1 {
				t.Fatal("baseline did not read DB and populate cache")
			}
			s.waitPending(0)
			if db.read(s.ctx, t, regions[1], name, &freshness{}) != seed {
				t.Fatal("slave not ready")
			}
		}},
		chaosStep{"фиксируем два изменения профиля и доставляем новое уведомление перед старым и повтором", func() {
			db.sql(s.ctx, t, "UPDATE profiles SET city='changed-once' WHERE label='target';")
			db.sql(s.ctx, t, "UPDATE profiles SET city='latest-committed' WHERE label='target';")
			current = db.city(s.ctx, t, name)
			if db.sql(s.ctx, t, "SELECT id || ':' || profile FROM changes ORDER BY id") != "1:target\n2:target" || current != "latest-committed" {
				t.Fatal("notification and PostgreSQL controls do not match")
			}
			r.phase("both changes committed but neither notification delivered")
			for _, region := range regions {
				if db.read(s.ctx, t, region, name, &freshness{}) != seed {
					t.Fatalf("%s cache unexpectedly fresh before an invalidation", region.name)
				}
			}
			var deliveries []int
			start = time.Now()
			for _, id := range []int{2, 1, 2} {
				got := db.sql(s.ctx, t, fmt.Sprintf("SELECT profile FROM changes WHERE id=%d", id))
				if got != name {
					t.Fatal("unexpected event")
				}
				ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
				ack, err := s.a.Delete(ctx, &pb.DeleteRequest{Key: db.prefix + got})
				cancel()
				if err != nil || ack.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED || ack.GetServedBy().GetRegion() != "region-a" {
					t.Fatalf("invalidate ID %d: %s %v", id, ack.GetStatus(), err)
				}
				deliveries = append(deliveries, id)
				r.measure("actual_delivery_order", deliveries)
				s.waitPending(0)
				for _, region := range regions {
					f := freshness{}
					if db.read(s.ctx, t, region, name, &f) != current {
						t.Fatalf("old or duplicate notification restored stale data in %s", region.name)
					}
					s.waitPending(0)
				}
			}
		}},
		chaosStep{"после каждой инвалидации кеш заново читает последнее значение из PostgreSQL", func() {
			r.measure("delivery_and_refill_ms", time.Since(start).Milliseconds())
			r.phase("out-of-order and duplicate deliveries neither resurrected stale content nor prevented refills")
		}},
	)
}
