package profiledemo

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"golang.org/x/sync/semaphore"
)

// Pulse uses its own mutable copy; the original synthetic profiles, the manual
// inspector, and all user-defined data remain untouched even after a crash.
type pulseKey struct{}

var errPulseIntegrity = errors.New("profile integrity check failed")

type pulseCounts struct {
	Select, Update, Get, Fill, Invalidate int
	SelectAttempts, UpdateAttempts        int
	failureStage                          pulseStage
	failureCause                          pulseCause
}
type pulsePoolStats struct {
	MaxOpen   int     `json:"max_open_connections"`
	Open      int     `json:"open_connections"`
	InUse     int     `json:"in_use"`
	WaitCount int64   `json:"wait_count"`
	WaitMS    float64 `json:"wait_ms"`
}

func (p *postgres) pulsePool() sql.DBStats { return p.db.Stats() }

type pulseLedger struct {
	mu                  sync.Mutex
	closed              bool
	done                chan struct{}
	active              int
	StartedRead         int         `json:"started_read"`
	StartedWrite        int         `json:"started_write"`
	CompletedRead       int         `json:"completed_read"`
	CompletedWrite      int         `json:"completed_write"`
	FailedRead          int         `json:"failed_read"`
	FailedWrite         int         `json:"failed_write"`
	IntegrityFailures   int         `json:"integrity_failures"`
	ResponseWriteErrors int         `json:"response_write_errors"`
	SelectAttempts      int         `json:"select_attempts"`
	UpdateAttempts      int         `json:"update_attempts"`
	Ops                 pulseCounts `json:"-"`
	written             map[int]bool
	poolStart           *sql.DBStats
	Pool                *pulsePoolStats `json:"pool,omitempty"`
	failures            map[PulseDependencyError]int
}

func newPulseLedger() *pulseLedger {
	return &pulseLedger{done: make(chan struct{}), written: map[int]bool{}, failures: map[PulseDependencyError]int{}}
}
func (l *pulseLedger) begin(write bool, repo pulseRepository) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	if l.StartedRead+l.StartedWrite == 0 {
		if p, ok := repo.(interface{ pulsePool() sql.DBStats }); ok {
			v := p.pulsePool()
			l.poolStart = &v
		}
	}
	l.active++
	if write {
		l.StartedWrite++
	} else {
		l.StartedRead++
	}
	return true
}
func (l *pulseLedger) finish(write bool, id int, m pulseCounts, failed, responseError, integrity bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active--
	if failed {
		stage, cause := m.failureStage, m.failureCause
		if stage == "" {
			stage = stageUnknown
		}
		if cause == "" {
			cause = causeUnknown
		}
		op := "read"
		if write {
			op = "write"
		}
		l.failures[PulseDependencyError{Operation: op, Stage: stage, Cause: cause}]++
	}
	if integrity {
		l.IntegrityFailures++
	}
	if write {
		l.CompletedWrite++
		if failed {
			l.FailedWrite++
		}
		if m.Update > 0 {
			l.written[id] = true
		}
	} else {
		l.CompletedRead++
		if failed {
			l.FailedRead++
		}
	}
	if responseError {
		l.ResponseWriteErrors++
	}
	l.SelectAttempts += m.SelectAttempts
	l.UpdateAttempts += m.UpdateAttempts
	l.Ops.Select += m.Select
	l.Ops.Update += m.Update
	l.Ops.Get += m.Get
	l.Ops.Fill += m.Fill
	l.Ops.Invalidate += m.Invalidate
	if l.closed && l.active == 0 {
		close(l.done)
	}
}
func (l *pulseLedger) seal() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.closed = true
		if l.active == 0 {
			close(l.done)
		}
	}
	return l.done
}
func (s *service) drainPulse(w http.ResponseWriter, r *http.Request) {
	s.pulse.mu.RLock()
	defer s.pulse.mu.RUnlock()
	if s.pulse.active != r.URL.Query().Get("namespace") || s.pulse.ledger == nil {
		fail(w, 409, "Benchmark namespace no longer active")
		return
	}
	l := s.pulse.ledger
	select {
	case <-l.seal():
	case <-r.Context().Done():
		fail(w, 503, "Benchmark phase did not drain")
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.poolStart != nil {
		if p, ok := s.repo.(interface{ pulsePool() sql.DBStats }); ok {
			v := p.pulsePool()
			d := v.WaitDuration - l.poolStart.WaitDuration
			n := v.WaitCount - l.poolStart.WaitCount
			if n >= 0 && d >= 0 {
				l.Pool = &pulsePoolStats{MaxOpen: v.MaxOpenConnections, Open: v.OpenConnections, InUse: v.InUse, WaitCount: n, WaitMS: float64(d) / float64(time.Millisecond)}
			}
		}
	}
	keys := make([]int, 0, len(l.written))
	for id := range l.written {
		keys = append(keys, id)
	}
	sort.Ints(keys)
	failures := make([]PulseDependencyError, 0, len(l.failures))
	for e, n := range l.failures {
		e.Count = n
		failures = append(failures, e)
	}
	sort.Slice(failures, func(i, j int) bool {
		a, b := failures[i], failures[j]
		if a.Operation != b.Operation {
			return a.Operation < b.Operation
		}
		if a.Stage != b.Stage {
			return a.Stage < b.Stage
		}
		return a.Cause < b.Cause
	})
	writeJSON(w, 200, struct {
		*pulseLedger
		Operations             map[string]int         `json:"ops"`
		Written                []int                  `json:"written_ids"`
		DependencyErrorVersion string                 `json:"dependency_error_version"`
		DependencyErrors       []PulseDependencyError `json:"dependency_errors,omitempty"`
	}{l, map[string]int{"select": l.Ops.Select, "update": l.Ops.Update, "get": l.Ops.Get, "fill": l.Ops.Fill, "invalidate": l.Ops.Invalidate}, keys, PulseDependencyErrorVersion, failures})
}

func pulseMeter(ctx context.Context) *pulseCounts {
	m, _ := ctx.Value(pulseKey{}).(*pulseCounts)
	return m
}

type pulseState struct {
	mu         sync.RWMutex
	active     string
	activeView view
	keys       [256]*semaphore.Weighted
	fills      pulseFills
	ledger     *pulseLedger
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
		return errPulseIntegrity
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
	s.pulse.ledger = newPulseLedger()
	for i := range s.pulse.keys {
		if s.pulse.keys[i] == nil {
			s.pulse.keys[i] = semaphore.NewWeighted(256)
		}
	}
	s.pulse.activeView = v
	writeJSON(w, 200, map[string]bool{"ready": true, "accounting_v1": true})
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
	lock := s.pulse.keys[id%len(s.pulse.keys)]
	write := r.Method == http.MethodPut
	responseError := false
	if q.Get("measured") == "1" {
		l := s.pulse.ledger
		if !l.begin(write, repo) {
			fail(w, 409, "Benchmark phase is sealed")
			return
		}
		defer func() {
			l.finish(write, id, meter, e != nil, responseError, errors.Is(e, errPulseIntegrity) || errors.Is(e, sql.ErrNoRows))
		}()
	}
	weight := int64(1)
	if write {
		weight = 256
	}
	e = lock.Acquire(ctx, weight)
	if e == nil {
		defer lock.Release(weight)
		e = ctx.Err()
	}
	var source string
	var data []byte
	if e != nil {
		// A cancelled lock wait never reaches a dependency.
		notePulseFailure(ctx, stageStripeLock, e)
	} else if write {
		city := "Pulse " + strconv.Itoa(id)
		if mode == "cache" {
			// Only the run's fixed projection is served in this namespace. Invalidate
			// before DB commit under the same lock used by its readers.
			var d *pb.DeleteResponse
			d, e = s.cache.Delete(ctx, &pb.DeleteRequest{Key: cacheKey(ns, id, v)})
			if e != nil {
				notePulseFailure(ctx, stageCacheInvalidate, e)
			} else {
				meter.Invalidate++
				if d.GetStatus() != pb.DeleteStatus_DELETE_STATUS_DELETED && d.GetStatus() != pb.DeleteStatus_DELETE_STATUS_NOT_FOUND {
					e = errors.New("cache invalidation failed")
					notePulseCause(ctx, stageCacheInvalidate, causeProtocol)
				}
			}
		}
		if e == nil {
			meter.UpdateAttempts++
			e = notePulseFailure(ctx, stageDBUpdate, repo.pulseUpdate(ctx, id, city))
			if e == nil {
				meter.Update++
				data, _ = json.Marshal(map[string]any{"id": id, "city": city})
				source = "write"
			}
		}
	} else {
		data, source, _, e = s.read(ctx, id, mode, ns, v)
	}
	for k, n := range map[string]int{"Select": meter.Select, "Update": meter.Update, "Get": meter.Get, "Fill": meter.Fill, "Invalidate": meter.Invalidate} {
		w.Header().Set("X-Pulse-"+k, strconv.Itoa(n))
	}
	w.Header().Set("X-Profile-Source", source)
	if e != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(503)
		responseError = json.NewEncoder(w).Encode(map[string]string{"error": "Benchmark profile operation failed"}) != nil
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, writeErr := w.Write(data)
	responseError = writeErr != nil
}
