//go:build e2e && chaos

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

type chaosPhase struct {
	Name     string `json:"name"`
	OffsetMS int64  `json:"offset_ms"`
}

type chaosReport struct {
	SchemaVersion int            `json:"schema_version"`
	Scenario      string         `json:"scenario"`
	Slug          string         `json:"slug"`
	Status        string         `json:"status"`
	StartedAt     time.Time      `json:"started_at"`
	DurationMS    int64          `json:"duration_ms"`
	SetupMS       *int64         `json:"setup_ms,omitempty"`
	ScenarioMS    *int64         `json:"scenario_ms,omitempty"`
	CleanupMS     *int64         `json:"cleanup_ms,omitempty"`
	Phases        []chaosPhase   `json:"phases"`
	Measurements  map[string]any `json:"measurements"`

	started   time.Time
	cleanupAt *int64
}

func newChaosReport(t *testing.T, slug string) *chaosReport {
	t.Helper()
	now := time.Now()
	r := &chaosReport{
		SchemaVersion: 1, Scenario: t.Name(), Slug: slug, StartedAt: now.UTC(), started: now,
		Phases: []chaosPhase{{Name: "started"}}, Measurements: make(map[string]any),
	}
	if path := os.Getenv("ORACACHE_CHAOS_REPORT"); path != "" {
		t.Cleanup(func() {
			r.DurationMS = time.Since(r.started).Milliseconds()
			r.Status = "pass"
			if t.Failed() {
				r.Status = "fail"
			} else if t.Skipped() {
				r.Status = "skip"
			}
			if r.cleanupAt != nil {
				length := r.DurationMS - *r.cleanupAt
				r.CleanupMS = &length
			}
			if err := r.write(path); err != nil {
				t.Errorf("chaos report: %v", err)
			}
		})
	}
	return r
}

func (r *chaosReport) phase(name string) {
	offset := time.Since(r.started).Milliseconds()
	r.Phases = append(r.Phases, chaosPhase{Name: name, OffsetMS: offset})
	if name == "ready" && r.SetupMS == nil {
		r.SetupMS = &offset
	}
}

func (r *chaosReport) measure(name string, value any) {
	r.Measurements[name] = value
}

func (r *chaosReport) cleanupStarted() {
	r.phase("cleanup")
	at := r.Phases[len(r.Phases)-1].OffsetMS
	r.cleanupAt = &at
	if r.SetupMS != nil {
		length := at - *r.SetupMS
		r.ScenarioMS = &length
	}
}

func (r *chaosReport) write(path string) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".chaos-report-*")
	if err != nil {
		return fmt.Errorf("create temporary report: %w", err)
	}
	defer os.Remove(file.Name())
	enc := json.NewEncoder(file)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		_ = file.Close()
		return fmt.Errorf("encode report: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close report: %w", err)
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return fmt.Errorf("install report: %w", err)
	}
	return nil
}

// The journal lives in the client process, outside the fault domain. Keys
// are retained here to reconcile, but deliberately never serialized.
type chaosJournal struct {
	confirmed []chaosAck
	seen      map[string]bool
	counts    chaosWriteCounts
}

type chaosAck struct {
	key      string
	cohort   string
	revision uint64
	digest   [sha256.Size]byte
}

type chaosWriteCounts struct {
	Attempts  int `json:"attempts"`
	Confirmed int `json:"confirmed"`
	Unknown   int `json:"unknown"`
	Rejected  int `json:"rejected"`
	Invalid   int `json:"invalid"`
}

func (j *chaosJournal) recordPut(key string, data []byte, cohort, wantRegion string, res *pb.PutResponse, err error) error {
	j.counts.Attempts++
	switch {
	case err != nil:
		j.counts.Unknown++
		return nil
	case res == nil || res.GetStatus() == pb.PutStatus_PUT_STATUS_UNSPECIFIED:
		j.counts.Invalid++
		return fmt.Errorf("missing Put response or application status")
	case res.GetStatus() != pb.PutStatus_PUT_STATUS_OK:
		j.counts.Rejected++
		return nil
	case res.GetRev() == 0 || res.GetServedBy().GetRegion() != wantRegion || res.GetServedBy().GetFailover():
		j.counts.Invalid++
		return fmt.Errorf("Put acknowledgement has no revision or was not served by the expected region")
	case j.seen[key]:
		j.counts.Invalid++
		return fmt.Errorf("duplicate confirmed key in unique-key experiment")
	}
	if j.seen == nil {
		j.seen = make(map[string]bool)
	}
	j.seen[key] = true
	j.counts.Confirmed++
	j.confirmed = append(j.confirmed, chaosAck{key: key, cohort: cohort, revision: res.GetRev(), digest: sha256.Sum256(data)})
	return nil
}

func (j *chaosJournal) summary() chaosWriteCounts {
	return j.counts
}

type chaosReadCounts struct {
	Checked     int `json:"checked"`
	Matched     int `json:"matched"`
	Missing     int `json:"missing"`
	Mismatch    int `json:"mismatch"`
	Unavailable int `json:"unavailable"`
}

type chaosReconciliation struct {
	Total    chaosReadCounts            `json:"total"`
	ByCohort map[string]chaosReadCounts `json:"by_cohort"`
}

type chaosReadClient interface {
	Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error)
}

func (j *chaosJournal) reconcile(ctx context.Context, c chaosReadClient, wantRegion string) chaosReconciliation {
	out := chaosReconciliation{ByCohort: make(map[string]chaosReadCounts)}
	req := pb.GetRequest{Hints: &pb.RoutingHints{PreferRegion: wantRegion, LocalOnly: true}}
	for _, ack := range j.confirmed {
		req.Key = ack.key
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		res, err := c.Get(call, &req)
		cancel()
		totals := out.ByCohort[ack.cohort]
		for _, counts := range []*chaosReadCounts{&out.Total, &totals} {
			counts.Checked++
			switch {
			case err != nil || res == nil:
				counts.Unavailable++
			case res.GetServedBy().GetRegion() != wantRegion || res.GetServedBy().GetFailover():
				counts.Mismatch++
			case res.GetStatus() == pb.GetStatus_GET_STATUS_MISS:
				counts.Missing++
			case res.GetStatus() == pb.GetStatus_GET_STATUS_HIT &&
				res.GetRev() == ack.revision && res.GetLatestRev() == ack.revision &&
				sha256.Sum256(res.GetData()) == ack.digest:
				counts.Matched++
			default:
				counts.Mismatch++
			}
		}
		out.ByCohort[ack.cohort] = totals
	}
	return out
}
