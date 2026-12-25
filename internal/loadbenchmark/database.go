package loadbenchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

// DatabaseConfig is an independent database observation obtained before timing.
type DatabaseConfig struct {
	ProfileCount           int     `json:"profile_count"`
	DatabaseBytes          int64   `json:"database_bytes"`
	SharedBuffersBytes     int64   `json:"shared_buffers_bytes"`
	BuffersToDatabaseRatio float64 `json:"buffers_to_database_ratio"`
}

// ConfigureProfileCount sets the deployment-controlled size before serving.
func (s *Service) ConfigureProfileCount(raw string) error {
	if raw == "" {
		raw = "10000"
	}
	n, err := strconv.Atoi(raw)
	if err != nil || (n != 10000 && n != 100000 && n != 1000000) {
		return fmt.Errorf("PROFILE_COUNT must be 10000, 100000 or 1000000")
	}
	s.profileCount = n
	return nil
}

func (s *Service) databaseConfig(ctx context.Context) (DatabaseConfig, error) {
	var d DatabaseConfig
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.control+"/database", nil)
	if err != nil {
		return d, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return d, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return d, fmt.Errorf("database config HTTP %d", res.StatusCode)
	}
	if err = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&d); err != nil {
		return d, err
	}
	if d.ProfileCount != s.profileCount || d.DatabaseBytes <= 0 || d.SharedBuffersBytes <= 0 || d.BuffersToDatabaseRatio <= 0 {
		return d, fmt.Errorf("database configuration does not match deployment PROFILE_COUNT")
	}
	return d, nil
}
