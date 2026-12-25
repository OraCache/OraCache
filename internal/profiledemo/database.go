package profiledemo

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
)

// ParseProfileCount accepts only supported synthetic fixture sizes.
func ParseProfileCount(raw string) (int, error) {
	if raw == "" {
		return 10000, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || (n != 10000 && n != 100000 && n != 1000000) {
		return 0, fmt.Errorf("PROFILE_COUNT must be 10000, 100000 or 1000000")
	}
	return n, nil
}

func fixtureCount(n int) int {
	if n == 0 {
		return 10000
	}
	return n
}

// DatabaseConfig describes the actual database footprint at an untimed observation.
type DatabaseConfig struct {
	ProfileCount           int     `json:"profile_count"`
	DatabaseBytes          int64   `json:"database_bytes"`
	SharedBuffersBytes     int64   `json:"shared_buffers_bytes"`
	BuffersToDatabaseRatio float64 `json:"buffers_to_database_ratio"`
}

func (p *postgres) databaseConfig(ctx context.Context) (DatabaseConfig, error) {
	var d DatabaseConfig
	err := p.db.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM profiles),pg_database_size(current_database()),pg_size_bytes(current_setting('shared_buffers'))").Scan(&d.ProfileCount, &d.DatabaseBytes, &d.SharedBuffersBytes)
	if err != nil {
		return d, err
	}
	if d.ProfileCount != fixtureCount(p.profileCount) || d.DatabaseBytes <= 0 || d.SharedBuffersBytes <= 0 {
		return d, fmt.Errorf("unexpected database fixture or buffer configuration")
	}
	d.BuffersToDatabaseRatio = float64(d.SharedBuffersBytes) / float64(d.DatabaseBytes)
	return d, nil
}

func (s *service) database(w http.ResponseWriter, r *http.Request) {
	repo, ok := s.repo.(interface {
		databaseConfig(context.Context) (DatabaseConfig, error)
	})
	if !ok {
		fail(w, 503, "Database configuration unavailable")
		return
	}
	d, err := repo.databaseConfig(r.Context())
	if err != nil {
		fail(w, 503, "Database configuration unavailable")
		return
	}
	writeJSON(w, 200, d)
}
