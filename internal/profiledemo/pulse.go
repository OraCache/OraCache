package profiledemo

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
)

// Pulse uses its own mutable copy; the original synthetic profiles, the manual
// inspector, and all user-defined data remain untouched even after a crash.
type pulseKey struct{}
type pulseCounts struct{ Select, Update, Get, Fill, Invalidate int }

func pulseMeter(ctx context.Context) *pulseCounts {
	m, _ := ctx.Value(pulseKey{}).(*pulseCounts)
	return m
}

type pulseState struct {
	mu         sync.RWMutex
	active     string
	activeView view
	keys       [256]sync.RWMutex
}

var pulseNamespace = regexp.MustCompile("^bench-[0-9a-f]{32}-(direct|cold|warm)$")

type pulseRepository interface {
	preparePulse(context.Context) error
	pulseUpdate(context.Context, int, string) error
	pulseWrites(context.Context) (int64, error)
}

func pulseSQL(query string) string {
	return strings.ReplaceAll(strings.ReplaceAll(query, "FROM profiles WHERE id=", "FROM pulse_profiles WHERE id="), "FROM profiles p WHERE p.id=", "FROM pulse_profiles p WHERE p.id=")
}
func (p *postgres) preparePulse(ctx context.Context) error {
	tx, e := p.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	// Legacy stand upgrade: create the full mutable copy once, then restore
	// only written rows. New managed datasets prepare this table at init.
	var exists bool
	if e = tx.QueryRowContext(ctx, "SELECT to_regclass('pulse_profiles') IS NOT NULL").Scan(&exists); e != nil {
		return e
	}
	if !exists {
		if _, e = tx.ExecContext(ctx, "CREATE TABLE pulse_profiles (LIKE profiles INCLUDING ALL)"); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO pulse_profiles SELECT * FROM profiles WHERE id>=2"); e != nil {
			return e
		}
	}
	if _, e = tx.ExecContext(ctx, "CREATE INDEX IF NOT EXISTS pulse_profiles_changed_idx ON pulse_profiles(id) WHERE city LIKE 'Pulse %'"); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "UPDATE pulse_profiles dst SET city=src.city FROM profiles src WHERE dst.city LIKE 'Pulse %' AND dst.id=src.id"); e != nil {
		return e
	}
	if !exists {
		if _, e = tx.ExecContext(ctx, "ANALYZE pulse_profiles"); e != nil {
			return e
		}
	}
	return tx.Commit()
}

const pulseUpdateSQL = "UPDATE pulse_profiles SET city=$1 WHERE id=$2"

func (p *postgres) pulseUpdate(ctx context.Context, id int, city string) error {
	r, e := p.db.ExecContext(ctx, pulseUpdateSQL, city, id)
	if e != nil {
		return e
	}
	n, e := r.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return errors.New("missing synthetic profile")
	}
	return nil
}
func (p *postgres) pulseWrites(ctx context.Context) (n int64, e error) {
	e = p.db.QueryRowContext(ctx, `SELECT coalesce(sum(calls),0)::bigint FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND query=$1`, pulseUpdateSQL).Scan(&n)
	return
}
func (s *service) preparePulse(w http.ResponseWriter, r *http.Request) {
	ns := r.URL.Query().Get("namespace")
	v := view(r.URL.Query().Get("view"))
	repo, ok := s.repo.(pulseRepository)
	if !ok || !pulseNamespace.MatchString(ns) || (v != basicView && v != overviewView) {
		fail(w, 400, "Invalid benchmark namespace")
		return
	}
	s.pulse.mu.Lock()
	defer s.pulse.mu.Unlock()
	if err := repo.preparePulse(r.Context()); err != nil {
		fail(w, 503, "Unable to prepare benchmark profiles")
		return
	}
	s.pulse.active = ns
	s.pulse.activeView = v
	writeJSON(w, 200, map[string]bool{"ready": true})
}
func (s *service) pulseProfile(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ns, mode, v := q.Get("namespace"), q.Get("mode"), view(q.Get("view"))
	id, e := strconv.Atoi(r.PathValue("id"))
	repo, ok := s.repo.(pulseRepository)
	if !ok || e != nil || id < 2 || id > fixtureCount(s.profileCount) || !pulseNamespace.MatchString(ns) || (v != basicView && v != overviewView) || (mode != "direct" && mode != "cache") {
		fail(w, 400, "Invalid benchmark profile")
		return
	}
	s.pulse.mu.RLock()
	defer s.pulse.mu.RUnlock()
	if s.pulse.active != ns || s.pulse.activeView != v {
		fail(w, 409, "Benchmark namespace no longer active")
		return
	}
	meter := pulseCounts{}
	ctx := context.WithValue(r.Context(), pulseKey{}, &meter)
	lock := &s.pulse.keys[id%len(s.pulse.keys)]
	var source string
	var data []byte
	if r.Method == http.MethodPut {
		lock.Lock()
		defer lock.Unlock()
		city := "Pulse " + strconv.Itoa(id)
		if mode == "cache" {
			// Only the run's fixed projection is served in this namespace. Invalidate
			// before DB commit under the same lock used by its readers.
			var d *pb.DeleteResponse
			d, e = s.cache.Delete(ctx, &pb.DeleteRequest{Key: cacheKey(ns, id, v)})
			if e == nil {
				meter.Invalidate++
				if d.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED && d.GetStatus() != pb.DeleteStatus_DELETE_STATUS_NOT_FOUND {
					e = errors.New("cache invalidation failed")
				}
			}
		}
		if e == nil {
			e = repo.pulseUpdate(ctx, id, city)
			if e == nil {
				meter.Update++
				data, _ = json.Marshal(map[string]any{"id": id, "city": city})
				source = "write"
			}
		}
	} else {
		lock.RLock()
		defer lock.RUnlock()
		data, source, _, e = s.read(ctx, id, mode, ns, v)
	}
	for k, n := range map[string]int{"Select": meter.Select, "Update": meter.Update, "Get": meter.Get, "Fill": meter.Fill, "Invalidate": meter.Invalidate} {
		w.Header().Set("X-Pulse-"+k, strconv.Itoa(n))
	}
	w.Header().Set("X-Profile-Source", source)
	if e != nil {
		fail(w, 503, "Benchmark profile operation failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
