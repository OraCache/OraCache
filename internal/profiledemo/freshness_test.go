package profiledemo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

func prove(t *testing.T, h http.Handler, old, next string, expected int) freshnessReport {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/profiles/1/freshness", strings.NewReader(fmt.Sprintf(`{"city":%q,"expected_city":%q}`, next, old))))
	if w.Code != expected {
		t.Fatalf("status %d expected %d: %s", w.Code, expected, w.Body.String())
	}
	var report freshnessReport
	if err := json.Unmarshal(w.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	return report
}

func TestFreshnessProofBothViewsUsesRealReadsAndConditionalUpdate(t *testing.T) {
	repo := &fakeRepo{city: "Paris"}
	cache := &fakeCache{values: map[string][]byte{}}
	h := (&service{repo: repo, cache: cache}).handler()
	report := prove(t, h, "Paris", "Berlin", 200)
	if report.ProfileID != 1 || report.State != "verified" || report.MutationState != "applied" ||
		report.PreviousCity != "Paris" || repo.city != "Berlin" || len(report.Steps) != 12 || len(report.Invalidations) != 2 ||
		report.StartedAt == "" || report.FinishedAt == "" {
		t.Fatalf("incorrect proof: %+v", report)
	}
	expected := []string{"direct", "miss", "hit", "direct", "miss", "hit", "direct", "miss", "hit", "direct", "miss", "hit"}
	var selects int
	for i, step := range report.Steps {
		city := "Paris"
		if i >= 6 {
			city = "Berlin"
		}
		if step.Source != expected[i] || step.City != city || len(step.PayloadSHA256) != 64 || step.PayloadBytes <= 0 ||
			(step.Source == "hit" && step.DBSelects != 0) || (step.Source != "hit" && step.DBSelects != 1) ||
			(step.MatchesDirect != nil && !*step.MatchesDirect) {
			t.Fatalf("invalid evidence %d: %+v", i, step)
		}
		selects += step.DBSelects
	}
	if selects != int(repo.reads) || selects != 8 || report.Steps[0].PayloadSHA256 == report.Steps[6].PayloadSHA256 ||
		report.Steps[0].PayloadSHA256 == report.Steps[3].PayloadSHA256 {
		t.Fatal("proof must preserve actual reads and distinguish payloads")
	}
	for _, event := range report.Invalidations {
		if event.Status != "deleted" || event.Key != cacheKey("manual", 1, event.View) {
			t.Fatalf("invalid delete evidence: %+v", event)
		}
	}
	// Repeating with a stale expected city is rejected before deleting a key.
	conflict := prove(t, h, "Paris", "Rome", 409)
	if conflict.MutationState != "not_applied" || conflict.Issue != "expected_city_changed" || repo.city != "Berlin" || len(conflict.Invalidations) != 0 {
		t.Fatalf("unsafe stale update: %+v", conflict)
	}
	// Explicit conditional restoration; never silently roll the DB back.
	restored := prove(t, h, "Berlin", "Paris", 200)
	if restored.State != "verified" || repo.city != "Paris" {
		t.Fatal("restore failed")
	}
}

type failingFreshnessCache struct {
	*fakeCache
	deleteCount int
	failSecond  bool
	pretend     bool
}

func (f *failingFreshnessCache) Delete(ctx context.Context, req *pb.DeleteRequest, opts ...grpc.CallOption) (*pb.DeleteResponse, error) {
	f.deleteCount++
	if f.failSecond && f.deleteCount == 2 {
		return nil, errors.New("test second key failure")
	}
	if f.pretend {
		return &pb.DeleteResponse{Status: pb.DeleteStatus_DELETE_STATUS_DELETED}, nil
	}
	return f.fakeCache.Delete(ctx, req, opts...)
}

type ambiguousFreshnessRepo struct{ *fakeRepo }

func (r *ambiguousFreshnessRepo) update(ctx context.Context, city string, expected *string) error {
	if err := r.fakeRepo.update(ctx, city, expected); err != nil {
		return err
	}
	return errors.New("test acknowledgement lost after database edit")
}

func TestFreshnessNeverClaimsSuccessOnMismatchOrPartialFailure(t *testing.T) {
	for _, tc := range []struct {
		name, mutation, issue string
		cache                 *failingFreshnessCache
		ambiguous             bool
	}{
		{name: "before stale hit", mutation: "not_applied", issue: "before_cache_mismatch", cache: &failingFreshnessCache{fakeCache: &fakeCache{values: map[string][]byte{cacheKey("manual", 1, basicView): []byte(`{"id":1,"city":"Old"}`)}}}},
		{name: "second deletion fails", mutation: "not_applied", issue: "invalidation_failed", cache: &failingFreshnessCache{fakeCache: &fakeCache{values: map[string][]byte{}}, failSecond: true}},
		{name: "stale after update", mutation: "applied", issue: "after_cache_mismatch", cache: &failingFreshnessCache{fakeCache: &fakeCache{values: map[string][]byte{}}, pretend: true}},
		{name: "unknown database acknowledgement", mutation: "unknown", issue: "update_status_unknown", cache: &failingFreshnessCache{fakeCache: &fakeCache{values: map[string][]byte{}}}, ambiguous: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := &fakeRepo{city: "Paris"}
			var repo repository = base
			if tc.ambiguous {
				repo = &ambiguousFreshnessRepo{fakeRepo: base}
			}
			h := (&service{repo: repo, cache: tc.cache}).handler()
			report := prove(t, h, "Paris", "Berlin", 503)
			if report.State != "incomplete" || report.MutationState != tc.mutation || report.Issue != tc.issue {
				t.Fatalf("false success or mutation state: %+v", report)
			}
			if tc.mutation == "not_applied" && base.city != "Paris" {
				t.Fatalf("edited after a failed precondition: %s", base.city)
			}
			if tc.cache.failSecond && (len(report.Invalidations) != 2 || report.Invalidations[0].Status != "deleted" || report.Invalidations[1].Status != "failed") {
				t.Fatalf("missing partial invalidation evidence: %+v", report.Invalidations)
			}
		})
	}
}

func TestFreshnessRejectsNoOpUnspecifiedAndCancelledEdits(t *testing.T) {
	repo := &fakeRepo{city: "Paris"}
	s := &service{repo: repo, cache: &fakeCache{values: map[string][]byte{}}}
	h := s.handler()
	for _, body := range []string{`{"city":"Rome"}`, `{"city":"Paris","expected_city":"Paris"}`, `{"city":"Rome","expected_city":"","id":2}`} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/profiles/1/freshness", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatalf("accepted invalid request %s: %d", body, w.Code)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	old := "Paris"
	report, code := s.runFreshness(ctx, cityChange{City: "Berlin", ExpectedCity: &old})
	if code != 503 || report.MutationState != "not_applied" || repo.city != "Paris" || repo.reads != 0 {
		t.Fatalf("cancelled proof changed data: %+v", report)
	}
}

type pausedFreshnessRepo struct {
	*fakeRepo
	started chan struct{}
	release chan struct{}
}

func (r *pausedFreshnessRepo) update(ctx context.Context, city string, expected *string) error {
	close(r.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.release:
		return r.fakeRepo.update(ctx, city, expected)
	}
}

func TestFreshnessSerializesManualReaderAcrossInvalidationAndUpdate(t *testing.T) {
	repo := &pausedFreshnessRepo{fakeRepo: &fakeRepo{city: "Paris"}, started: make(chan struct{}), release: make(chan struct{})}
	h := (&service{repo: repo, cache: &fakeCache{values: map[string][]byte{}}}).handler()
	proofDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/profiles/1/freshness", strings.NewReader(`{"city":"Rome","expected_city":"Paris"}`)))
		proofDone <- w
	}()
	<-repo.started
	readDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/profiles/1?mode=cache&view=basic", nil))
		readDone <- w
	}()
	close(repo.release)
	if w := <-proofDone; w.Code != 200 {
		t.Fatalf("proof interrupted: %d %s", w.Code, w.Body)
	}
	if w := <-readDone; w.Code != 200 || w.Header().Get("X-Profile-Source") != "hit" || !strings.Contains(w.Body.String(), "Rome") {
		t.Fatalf("concurrent read saw stale or incomplete profile: %d %s", w.Code, w.Body)
	}
}
