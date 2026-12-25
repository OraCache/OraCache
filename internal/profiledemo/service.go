// Package profiledemo implements the demo application, outside OraCache's core.
package profiledemo

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// ReadSQL is identical in direct and cache-aside modes.
const ReadSQL = "SELECT json_build_object('id',id,'full_name',full_name,'age',age,'city',city,'bio',bio)::text FROM profiles WHERE id=$1"

// OverviewSQL assembles a real social-profile projection from indexed relations.
// Related profiles expose immutable names only, so changing profile 1's city
// cannot invalidate another profile's overview.
const OverviewSQL = `SELECT json_build_object(
    'id',p.id,'full_name',p.full_name,'age',p.age,'city',p.city,'bio',p.bio,
    'connections',(SELECT json_agg(json_build_object('id',f.id,'name',f.full_name,'kind',c.kind) ORDER BY f.id)
        FROM profile_connections c JOIN profiles f ON f.id=c.friend_id WHERE c.profile_id=p.id),
    'activity',(SELECT json_object_agg(kind,n ORDER BY kind) FROM
        (SELECT kind,count(*) AS n FROM profile_activity WHERE profile_id=p.id GROUP BY kind) a)
)::text FROM profiles p WHERE p.id=$1`

// Only the two profile SELECT shapes are counted. The stats query itself is
// not measured workload. Sums are cumulative, sampled at phase boundaries.
const statsSQL = `SELECT coalesce(sum(calls),0)::bigint,
    coalesce(sum(total_exec_time::numeric),0)::double precision,
    coalesce(sum(shared_blks_hit),0)::bigint,
    coalesce(sum(shared_blks_read),0)::bigint,
    coalesce(sum(rows),0)::bigint,
    coalesce(sum(temp_blks_read),0)::bigint,
    coalesce(sum(temp_blks_written),0)::bigint,
    coalesce((SELECT extract(epoch FROM stats_reset)::text FROM pg_stat_statements_info),''),
    coalesce((SELECT dealloc FROM pg_stat_statements_info),0)::bigint
FROM pg_stat_statements
WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
  AND (query LIKE 'SELECT json_build_object(%FROM profiles WHERE id=$1'
    OR query LIKE 'SELECT json_build_object(%FROM profiles p WHERE p.id=$1' OR query LIKE 'SELECT json_build_object(%FROM pulse_profiles WHERE id=$1' OR query LIKE 'SELECT json_build_object(%FROM pulse_profiles p WHERE p.id=$1')`

type postgresWork struct {
	ExecutionMS float64 `json:"execution_ms"`
	SharedHits  int64   `json:"shared_blks_hit"`
	SharedReads int64   `json:"shared_blks_read"`
	Rows        int64   `json:"rows"`
	TempReads   int64   `json:"temp_blks_read"`
	TempWrites  int64   `json:"temp_blks_written"`
	StatsReset  string  `json:"stats_reset"`
	Dealloc     int64   `json:"dealloc"`
}

type databaseStats struct {
	Calls int64
	Work  postgresWork
}

type view string

const (
	basicView    view = "basic"
	overviewView view = "overview"
)

type repository interface {
	read(context.Context, int, view) ([]byte, error)
	update(context.Context, string, *string) error
	stats(context.Context) (databaseStats, error)
	ready(context.Context) error
}

type postgres struct {
	db           *sql.DB
	seeded       atomic.Bool
	profileCount int
}

func (p *postgres) read(ctx context.Context, id int, v view) ([]byte, error) {
	query := ReadSQL
	if v == overviewView {
		query = OverviewSQL
	}
	if ctx.Value(pulseKey{}) != nil {
		query = pulseSQL(query)
	}
	var payload []byte
	err := p.db.QueryRowContext(ctx, query, id).Scan(&payload)
	return payload, err
}
func (p *postgres) update(ctx context.Context, city string, expected *string) error {
	query := "UPDATE profiles SET city=$1 WHERE id=1"
	args := []any{city}
	if expected != nil {
		query += " AND city=$2"
		args = append(args, *expected)
	}
	r, err := p.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err == nil && n != 1 {
		if expected != nil {
			return errCityChanged
		}
		return sql.ErrNoRows
	}
	return err
}
func (p *postgres) stats(ctx context.Context) (databaseStats, error) {
	return p.queryStats(ctx, statsSQL)
}
func (p *postgres) pulseStats(ctx context.Context) (databaseStats, error) {
	q := strings.Replace(statsSQL, "query LIKE 'SELECT json_build_object(%FROM profiles WHERE id=$1'\n    OR query LIKE 'SELECT json_build_object(%FROM profiles p WHERE p.id=$1' OR ", "", 1)
	return p.queryStats(ctx, q)
}
func (p *postgres) queryStats(ctx context.Context, query string) (databaseStats, error) {
	var v databaseStats
	err := p.db.QueryRowContext(ctx, query).Scan(&v.Calls, &v.Work.ExecutionMS, &v.Work.SharedHits, &v.Work.SharedReads, &v.Work.Rows, &v.Work.TempReads, &v.Work.TempWrites, &v.Work.StatsReset, &v.Work.Dealloc)
	return v, err
}
func (p *postgres) ready(ctx context.Context) error {
	if p.seeded.Load() {
		return p.db.PingContext(ctx)
	}
	var count int
	if err := p.db.QueryRowContext(ctx, "SELECT count(*) FROM profiles").Scan(&count); err != nil {
		return err
	}
	if count != fixtureCount(p.profileCount) {
		return fmt.Errorf("unexpected seed count %d", count)
	}
	_, err := p.stats(ctx)
	if err == nil {
		p.seeded.Store(true)
	}
	return err
}

type gateway interface {
	Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error)
	Put(context.Context, *pb.PutRequest, ...grpc.CallOption) (*pb.PutResponse, error)
	Delete(context.Context, *pb.DeleteRequest, ...grpc.CallOption) (*pb.DeleteResponse, error)
}

type service struct {
	pulse        pulseState
	profileCount int
	repo         repository
	cache        gateway
	routes       string
	http         *http.Client
	selects      atomic.Int64
	pulseSelects atomic.Int64
	manual       sync.Mutex
}

var namespacePattern = regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,62}$")

// Handler creates the profile API backed by a shared DB connection pool and
// OraCache Gateway. The manual profile has single-process write semantics.
func Handler(db *sql.DB, cache pb.CacheGatewayClient, routes string) http.Handler {
	return HandlerWithProfileCount(db, cache, routes, 10000)
}

// HandlerWithProfileCount configures the fixture size checked by health.
func HandlerWithProfileCount(db *sql.DB, cache pb.CacheGatewayClient, routes string, count int) http.Handler {
	return (&service{profileCount: count, repo: &postgres{db: db, profileCount: count}, cache: cache, routes: routes, http: &http.Client{Timeout: 2 * time.Second}}).handler()
}
func (s *service) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /pulse/prepare", s.preparePulse)
	mux.HandleFunc("POST /pulse/drain", s.drainPulse)
	mux.HandleFunc("GET /pulse/profiles/{id}", s.pulseProfile)
	mux.HandleFunc("PUT /pulse/profiles/{id}", s.pulseProfile)
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /database", s.database)
	mux.HandleFunc("GET /stats", s.stats)
	mux.HandleFunc("GET /profiles/{id}", s.profile)
	mux.HandleFunc("POST /profiles/1", s.update)
	mux.HandleFunc("POST /profiles/1/freshness", s.freshness)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
func (s *service) health(w http.ResponseWriter, r *http.Request) {
	if err := s.repo.ready(r.Context()); err != nil {
		fail(w, 503, "Profile database not ready")
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, s.routes, nil)
	if err != nil {
		fail(w, 503, "Gateway route URL invalid")
		return
	}
	res, err := s.http.Do(req)
	if err != nil {
		fail(w, 503, "Gateway routes unavailable")
		return
	}
	defer res.Body.Close()
	var routes struct {
		Read  map[string]json.RawMessage `json:"read_routes"`
		Write map[string]json.RawMessage `json:"write_routes"`
	}
	if res.StatusCode != 200 || json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&routes) != nil || len(routes.Read) == 0 || len(routes.Write) == 0 {
		fail(w, 503, "Gateway routes not ready")
		return
	}
	writeJSON(w, 200, map[string]bool{"ready": true})
}
func (s *service) stats(w http.ResponseWriter, r *http.Request) {
	pg, err := s.repo.stats(r.Context())
	appSelects := s.selects.Load()
	if r.URL.Query().Get("pulse") == "1" {
		if repo, ok := s.repo.(interface {
			pulseStats(context.Context) (databaseStats, error)
		}); ok {
			pg, err = repo.pulseStats(r.Context())
			appSelects = s.pulseSelects.Load()
		}
	}
	if err != nil {
		fail(w, 503, "PostgreSQL statistics unavailable")
		return
	}
	out := map[string]any{"app_selects": appSelects, "pg_selects": pg.Calls, "pg_work": pg.Work}
	if r.URL.Query().Get("pulse") == "1" {
		repo, ok := s.repo.(pulseRepository)
		if !ok {
			fail(w, 503, "No benchmark counters")
			return
		}
		writes, e := repo.pulseWrites(r.Context())
		if e != nil {
			fail(w, 503, "Benchmark counters unavailable")
			return
		}
		out["pg_updates"] = writes
	}
	writeJSON(w, 200, out)
}
func cacheKey(namespace string, id int, v view) string {
	if v == basicView {
		return fmt.Sprintf("profile-demo:%s:%d", namespace, id)
	}
	return fmt.Sprintf("profile-demo:%s:%s:%d", namespace, v, id)
}
func (s *service) readDB(ctx context.Context, id int, v view) ([]byte, error) {
	if m := pulseMeter(ctx); m != nil {
		m.SelectAttempts++
		s.pulseSelects.Add(1)
	}
	s.selects.Add(1)
	data, err := s.repo.read(ctx, id, v)
	return data, notePulseFailure(ctx, stageDBSelect, err)
}
func (s *service) profile(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	mode := r.URL.Query().Get("mode")
	if mode == "" {
		mode = "direct"
	}
	ns := r.URL.Query().Get("namespace")
	if ns == "" {
		ns = "manual"
	}
	v := view(r.URL.Query().Get("view"))
	if v == "" {
		v = basicView
	}
	if err != nil || (v != basicView && v != overviewView) || id < 1 || id > fixtureCount(s.profileCount) || !namespacePattern.MatchString(ns) || (mode != "direct" && mode != "cache") || (id == 1 && ns != "manual") {
		fail(w, 400, "Invalid profile ID, mode, view or namespace")
		return
	}
	// Only profile 1 may be changed. All its readers share the same lock;
	// benchmark IDs are immutable and can be served concurrently.
	if id == 1 {
		s.manual.Lock()
		defer s.manual.Unlock()
	}
	payload, source, dbQueries, err := s.read(r.Context(), id, mode, ns, v)
	w.Header().Set("X-DB-Queries", strconv.Itoa(dbQueries))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			fail(w, 404, "Profile not found")
			return
		}
		fail(w, 503, "Profile dependency could not complete request")
		return
	}
	w.Header().Set("X-Profile-Source", source)
	// The operator can inspect the exact synthetic manual key. Do not expose
	// per-run namespaces or add header work to measured benchmark requests.
	if ns == "manual" && mode == "cache" {
		w.Header().Set("X-Profile-Cache-Key", cacheKey(ns, id, v))
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(payload)
}
func (s *service) read(ctx context.Context, id int, mode, ns string, v view) ([]byte, string, int, error) {
	if mode == "direct" {
		data, err := s.readDB(ctx, id, v)
		if m := pulseMeter(ctx); m != nil && err == nil {
			m.Select++
		}
		return data, "direct", 1, err
	}
	key := cacheKey(ns, id, v)
	hit, err := s.cache.Get(ctx, &pb.GetRequest{Key: key})
	if err != nil {
		return nil, "", 0, notePulseFailure(ctx, stageCacheGet, fmt.Errorf("cache get: %w", err))
	}
	if m := pulseMeter(ctx); m != nil {
		m.Get++
	}
	switch hit.GetStatus() {
	case pb.GetStatus_GET_STATUS_HIT:
		if !json.Valid(hit.GetData()) {
			return nil, "", 0, notePulseFailure(ctx, stageCacheGet, errPulseIntegrity)
		}
		return hit.GetData(), "hit", 0, nil
	case pb.GetStatus_GET_STATUS_MISS:
	default:
		notePulseCause(ctx, stageCacheGet, causeProtocol)
		return nil, "", 0, fmt.Errorf("unexpected cache get status %s", hit.GetStatus())
	}
	// A MISS can retain a CAS revision after the newest value was explicitly deleted.
	expectedRev := hit.GetLatestRev()
	// Pulse readers already hold the outer read lock against invalidation.
	// Serialize only misses for the same key; recheck after acquiring because
	// another fill can finish between the initial MISS and our reservation.
	if m := pulseMeter(ctx); m != nil {
		release, err := s.pulse.fills.acquire(ctx, key)
		if err != nil {
			return nil, "", 0, notePulseFailure(ctx, stageMissLock, err)
		}
		defer release()
		current, err := s.cache.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil {
			return nil, "", 0, notePulseFailure(ctx, stageCacheRecheck, fmt.Errorf("cache miss recheck: %w", err))
		}
		m.Get++
		switch current.GetStatus() {
		case pb.GetStatus_GET_STATUS_HIT:
			if !json.Valid(current.GetData()) {
				return nil, "", 0, notePulseFailure(ctx, stageCacheRecheck, errPulseIntegrity)
			}
			return current.GetData(), "hit", 0, nil
		case pb.GetStatus_GET_STATUS_MISS:
			expectedRev = current.GetLatestRev()
		default:
			notePulseCause(ctx, stageCacheRecheck, causeProtocol)
			return nil, "", 0, fmt.Errorf("unexpected cache recheck status %s", current.GetStatus())
		}
	}
	data, err := s.readDB(ctx, id, v)
	if err != nil {
		return nil, "", 1, err
	}
	if m := pulseMeter(ctx); m != nil {
		m.Select++
	} // A concurrent fill can win between the MISS and this conditional PUT.
	// Re-read the winning value; never overwrite it with an unconditional PUT.
	written, err := s.cache.Put(ctx, &pb.PutRequest{Key: key, Data: data, ExpectedRev: proto.Uint64(expectedRev)})
	if err != nil {
		return nil, "", 1, notePulseFailure(ctx, stageCacheFill, fmt.Errorf("cache put: %w", err))
	}
	if m := pulseMeter(ctx); m != nil {
		m.Fill++
	}
	switch written.GetStatus() {
	case pb.PutStatus_PUT_STATUS_OK:
		return data, "miss", 1, nil
	case pb.PutStatus_PUT_STATUS_CONFLICT:
		winner, err := s.cache.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil {
			return nil, "", 1, notePulseFailure(ctx, stageCacheConflict, fmt.Errorf("cache conflict re-read: %w", err))
		}
		if m := pulseMeter(ctx); m != nil {
			m.Get++
		}
		if winner.GetStatus() == pb.GetStatus_GET_STATUS_HIT && !json.Valid(winner.GetData()) {
			return nil, "", 1, notePulseFailure(ctx, stageCacheConflict, errPulseIntegrity)
		}
		if winner.GetStatus() != pb.GetStatus_GET_STATUS_HIT {
			notePulseCause(ctx, stageCacheConflict, causeConflict)
			return nil, "", 1, errors.New("cache conflict not resolved")
		}
		return winner.GetData(), "miss", 1, nil
	default:
		notePulseCause(ctx, stageCacheFill, causeProtocol)
		return nil, "", 1, fmt.Errorf("unexpected cache put status %s", written.GetStatus())
	}
}
func (s *service) update(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeCityChange(w, r, false)
	if !ok {
		return
	}
	s.manual.Lock()
	defer s.manual.Unlock()
	// Invalidate BEFORE committing: on a process crash after UPDATE, a
	// persistent dirty HIT cannot survive. No concurrent reader can refill
	// until the UPDATE finishes. If deletion fails, do not change the DB.
	// This demonstration deliberately supports just one profile-service replica.
	if _, ok := s.deleteManualKeys(r.Context()); !ok {
		fail(w, 503, "Invalidation failed; profile was not updated")
		return
	}
	if err := s.repo.update(r.Context(), req.City, req.ExpectedCity); err != nil {
		if errors.Is(err, errCityChanged) {
			fail(w, 409, "Profile city changed; refresh the current profile")
			return
		}
		fail(w, 503, "Profile update failed")
		return
	}
	writeJSON(w, 200, map[string]string{"city": req.City, "cache": "invalidated"})
}
