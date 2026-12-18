//go:build e2e && chaos

package e2e

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func TestMetricRequiresOneMatchingSeries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "# TYPE refresh_total counter")
		fmt.Fprintln(w, `refresh_total{result="ok",instance="1"} 8`)
		fmt.Fprintln(w, `refresh_total{result="rpc_error",instance="1"} 2`)
	}))
	defer srv.Close()
	got, err := chaosMetric(t.Context(), srv.URL, "refresh_total", map[string]string{"result": "rpc_error"})
	if err != nil || got != 2 {
		t.Fatalf("got %g, %v; want exactly 2 errors", got, err)
	}
	for _, labels := range []map[string]string{nil, {"result": "missing"}} {
		if _, err := chaosMetric(t.Context(), srv.URL, "refresh_total", labels); err == nil {
			t.Fatalf("ambiguous or missing series accepted for %v", labels)
		}
	}
}

// The labels are a subset, but the result must be unambiguous. In particular,
// a missing outbox metric is never zero and cannot prove delivery.
func chaosMetric(ctx context.Context, endpoint, metric string, labels map[string]string) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, fmt.Errorf("create metrics request: %w", err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("fetch metrics: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("GET /metrics: %s", res.Status)
	}
	decoder := expfmt.SampleDecoder{Dec: expfmt.NewDecoder(res.Body, expfmt.FmtText), Opts: &expfmt.DecodeOptions{}}
	var value float64
	matches := 0
	for {
		var samples model.Vector
		err := decoder.Decode(&samples)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, fmt.Errorf("decode metrics: %w", err)
		}
	sampleLoop:
		for _, sample := range samples {
			if string(sample.Metric[model.MetricNameLabel]) != metric {
				continue
			}
			for k, want := range labels {
				if got, ok := sample.Metric[model.LabelName(k)]; !ok || string(got) != want {
					continue sampleLoop
				}
			}
			value = float64(sample.Value)
			matches++
		}
	}
	if matches != 1 || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, fmt.Errorf("expected one finite %s sample, got %d (last %g)", metric, matches, value)
	}
	return value, nil
}
