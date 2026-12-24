package profiledemo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
)

var errCityChanged = errors.New("profile city changed")

type cityChange struct {
	City         string  `json:"city"`
	ExpectedCity *string `json:"expected_city,omitempty"`
}

func validCity(city string) bool {
	return strings.TrimSpace(city) != "" && utf8.RuneCountInString(city) <= 100
}

func decodeCityChange(w http.ResponseWriter, r *http.Request, requireExpected bool) (cityChange, bool) {
	var req cityChange
	r.Body = http.MaxBytesReader(w, r.Body, 2048)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if d.Decode(&req) != nil || !errors.Is(d.Decode(new(json.RawMessage)), io.EOF) ||
		!validCity(req.City) || (req.ExpectedCity != nil && !validCity(*req.ExpectedCity)) {
		fail(w, 400, "Expected a city of 1–100 characters")
		return cityChange{}, false
	}
	if requireExpected && (req.ExpectedCity == nil || *req.ExpectedCity == req.City) {
		fail(w, 400, "Expected the current city and a different new city")
		return cityChange{}, false
	}
	return req, true
}

type invalidationEvidence struct {
	View   view   `json:"view"`
	Key    string `json:"key"`
	Status string `json:"status"`
}

// Only the two public synthetic manual keys are touched. This helper is called
// under the profile-service manual lock, never from a measured benchmark phase.
func (s *service) deleteManualKeys(ctx context.Context) ([]invalidationEvidence, bool) {
	out := make([]invalidationEvidence, 0, 2)
	for _, v := range []view{basicView, overviewView} {
		key := cacheKey("manual", 1, v)
		res, err := s.cache.Delete(ctx, &pb.DeleteRequest{Key: key})
		evidence := invalidationEvidence{View: v, Key: key, Status: "failed"}
		if err == nil {
			switch res.GetStatus() {
			case pb.DeleteStatus_DELETE_STATUS_DELETED:
				evidence.Status = "deleted"
			case pb.DeleteStatus_DELETE_STATUS_NOT_FOUND:
				evidence.Status = "not_found"
			}
		}
		out = append(out, evidence)
		if evidence.Status == "failed" {
			return out, false
		}
	}
	return out, true
}

type freshnessStep struct {
	View          view   `json:"view"`
	Stage         string `json:"stage"`
	Source        string `json:"source,omitempty"`
	DBSelects     int    `json:"db_selects"`
	City          string `json:"city,omitempty"`
	PayloadSHA256 string `json:"payload_sha256,omitempty"`
	PayloadBytes  int    `json:"payload_bytes,omitempty"`
	MatchesDirect *bool  `json:"matches_direct,omitempty"`
	Error         string `json:"error,omitempty"`
}

type freshnessReport struct {
	ProfileID     int                    `json:"profile_id"`
	State         string                 `json:"state"`
	MutationState string                 `json:"mutation_state"`
	ExpectedCity  string                 `json:"expected_city"`
	PreviousCity  string                 `json:"previous_city,omitempty"`
	RequestedCity string                 `json:"requested_city"`
	StartedAt     string                 `json:"started_at"`
	FinishedAt    string                 `json:"finished_at"`
	Steps         []freshnessStep        `json:"steps"`
	Invalidations []invalidationEvidence `json:"invalidations"`
	Issue         string                 `json:"issue,omitempty"`
}

// captureFreshness uses the same service read path as the normal API and
// compares full exact JSON bytes by digest. No cache-hit source or SQL count
// is inferred from the requested mode.
func (s *service) captureFreshness(ctx context.Context, v view, stage, mode string) freshnessStep {
	step := freshnessStep{View: v, Stage: stage}
	payload, source, selects, err := s.read(ctx, 1, mode, "manual", v)
	step.Source, step.DBSelects = source, selects
	if err != nil {
		step.Error = "read_failed"
		return step
	}
	var profile struct {
		ID   int    `json:"id"`
		City string `json:"city"`
	}
	if json.Unmarshal(payload, &profile) != nil || profile.ID != 1 || !validCity(profile.City) {
		step.Error = "invalid_profile"
		return step
	}
	sum := sha256.Sum256(payload)
	step.City, step.PayloadBytes, step.PayloadSHA256 = profile.City, len(payload), hex.EncodeToString(sum[:])
	return step
}

func (step *freshnessStep) compare(direct freshnessStep) bool {
	match := step.Error == "" && direct.Error == "" && step.PayloadSHA256 != "" &&
		step.PayloadSHA256 == direct.PayloadSHA256 && step.PayloadBytes == direct.PayloadBytes && step.City == direct.City
	step.MatchesDirect = &match
	return match
}

func (s *service) freshness(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeCityChange(w, r, true)
	if !ok {
		return
	}
	// The Console proxy uses a four-second client timeout; keep the entire
	// proof within three seconds. Lock acquisition can outlive cancellation,
	// so runFreshness checks the context before taking any action.
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	s.manual.Lock()
	report, status := s.runFreshness(ctx, req)
	s.manual.Unlock()
	writeJSON(w, status, report)
}

func (s *service) runFreshness(ctx context.Context, req cityChange) (report freshnessReport, status int) {
	report = freshnessReport{
		ProfileID: 1, State: "incomplete", MutationState: "not_applied", ExpectedCity: *req.ExpectedCity,
		RequestedCity: req.City, StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Steps: []freshnessStep{}, Invalidations: []invalidationEvidence{},
	}
	defer func() { report.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano) }()
	stop := func(issue string, code int) (freshnessReport, int) {
		report.Issue = issue
		return report, code
	}
	if ctx.Err() != nil {
		return stop("deadline_before_update", http.StatusServiceUnavailable)
	}

	// Establish a truthful old direct value and a warm, matching cached value
	// in both views before the explicit conditional database edit.
	for _, v := range []view{basicView, overviewView} {
		direct := s.captureFreshness(ctx, v, "before_direct", "direct")
		report.Steps = append(report.Steps, direct)
		if direct.Error != "" || direct.Source != "direct" || direct.DBSelects != 1 {
			return stop("before_read_failed", http.StatusServiceUnavailable)
		}
		if report.PreviousCity == "" {
			report.PreviousCity = direct.City
		}
		if direct.City != *req.ExpectedCity {
			return stop("expected_city_changed", http.StatusConflict)
		}
		first := s.captureFreshness(ctx, v, "before_fill", "cache")
		matches := first.compare(direct)
		report.Steps = append(report.Steps, first)
		if !matches || !((first.Source == "hit" && first.DBSelects == 0) || (first.Source == "miss" && first.DBSelects == 1)) {
			return stop("before_cache_mismatch", http.StatusServiceUnavailable)
		}
		hit := s.captureFreshness(ctx, v, "before_hit", "cache")
		matches = hit.compare(direct)
		report.Steps = append(report.Steps, hit)
		if !matches || hit.Source != "hit" || hit.DBSelects != 0 {
			return stop("before_cache_mismatch", http.StatusServiceUnavailable)
		}
	}

	if ctx.Err() != nil {
		return stop("deadline_before_update", http.StatusServiceUnavailable)
	}
	var deleted bool
	report.Invalidations, deleted = s.deleteManualKeys(ctx)
	if !deleted {
		return stop("invalidation_failed", http.StatusServiceUnavailable)
	}
	if ctx.Err() != nil {
		return stop("deadline_before_update", http.StatusServiceUnavailable)
	}
	// Compare-and-set at the database as well as under the service lock.
	// Other direct SQL clients are outside this isolated demo's mutex.
	if err := s.repo.update(ctx, req.City, req.ExpectedCity); err != nil {
		if errors.Is(err, errCityChanged) {
			return stop("expected_city_changed", http.StatusConflict)
		}
		// Network/cancellation errors may arrive after database commit.
		report.MutationState = "unknown"
		return stop("update_status_unknown", http.StatusServiceUnavailable)
	}
	report.MutationState = "applied"

	for _, v := range []view{basicView, overviewView} {
		direct := s.captureFreshness(ctx, v, "after_direct", "direct")
		report.Steps = append(report.Steps, direct)
		if direct.Error != "" || direct.Source != "direct" || direct.DBSelects != 1 || direct.City != req.City {
			return stop("after_read_failed", http.StatusServiceUnavailable)
		}
		miss := s.captureFreshness(ctx, v, "after_miss", "cache")
		matches := miss.compare(direct)
		report.Steps = append(report.Steps, miss)
		if !matches || miss.Source != "miss" || miss.DBSelects != 1 {
			return stop("after_cache_mismatch", http.StatusServiceUnavailable)
		}
		hit := s.captureFreshness(ctx, v, "after_hit", "cache")
		matches = hit.compare(direct)
		report.Steps = append(report.Steps, hit)
		if !matches || hit.Source != "hit" || hit.DBSelects != 0 {
			return stop("after_cache_mismatch", http.StatusServiceUnavailable)
		}
	}
	report.State = "verified"
	return report, http.StatusOK
}
