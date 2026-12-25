package loadbenchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func waitForMeasuredRequest(t *testing.T, ctx context.Context, svc *Service) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		r := svc.current()
		if r.Live != nil && r.Live.Completed > 0 {
			return
		}
		if r.State != "running" {
			t.Fatalf("run ended before measurement: %+v", r)
		}
		select {
		case <-ctx.Done():
			t.Fatal("measurement did not start")
		case <-ticker.C:
		}
	}
}

func TestCancelOneRunAndArchiveAfterCleanup(t *testing.T) {
	proxy := makeFakeToxi()
	admin := httptest.NewServer(proxy)
	defer admin.Close()
	target := httptest.NewServer(&fakeProfiles{cache: map[string]bool{}})
	defer target.Close()
	svc, err := NewWithNetwork(target.URL, target.URL, admin.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 8*time.Second)
	defer stop()
	h := svc.Handler(ctx)
	invoke := func(method, path, payload string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(payload)))
		if w.Code != want {
			t.Fatalf("%s %s: %d want %d: %s", method, path, w.Code, want, w.Body.String())
		}
		return w
	}
	start := invoke(http.MethodPost, "/runs", `{"requests":100,"rps":20,"network":{"client_rtt_ms":60}}`, 202)
	var begun Run
	if err := json.Unmarshal(start.Body.Bytes(), &begun); err != nil || !validRunID(begun.ID) {
		t.Fatalf("invalid run: %s %v", start.Body.String(), err)
	}
	waitForMeasuredRequest(t, ctx, svc)
	invoke(http.MethodPost, "/runs/bad/cancel", "{}", 400)
	invoke(http.MethodPost, "/runs/"+strings.Repeat("a", 32)+"/cancel", "{}", 409)
	if svc.current().CancelRequested {
		t.Fatal("different ID stopped current run")
	}
	invoke(http.MethodPost, "/runs/"+begun.ID+"/cancel", "{}", 202)
	svc.Wait()
	result := svc.current()
	if result.State != "cancelled" || !result.CancelRequested || result.Error != "" || result.FinishedAt == "" || len(result.Series) == 0 || !result.Series[len(result.Series)-1].Partial {
		t.Fatalf("cancelled result not preserved: %+v", result)
	}
	if err := svc.verifyNetwork(ctx, Network{}); err != nil {
		t.Fatalf("cancel did not reset RTT: %v", err)
	}
	invoke(http.MethodPost, "/runs/"+begun.ID+"/cancel", "{}", 409)
	history := invoke(http.MethodGet, "/runs/history", "", 200)
	var summaries []Run
	if err := json.Unmarshal(history.Body.Bytes(), &summaries); err != nil || len(summaries) != 1 || summaries[0].ID != begun.ID || len(summaries[0].Series) != 0 {
		t.Fatalf("invalid history summary: %s %v", history.Body.String(), err)
	}
	item := invoke(http.MethodGet, "/runs/"+begun.ID, "", 200)
	var archived Run
	if err := json.Unmarshal(item.Body.Bytes(), &archived); err != nil || len(archived.Series) == 0 || archived.State != "cancelled" {
		t.Fatalf("archive lost observations: %s %v", item.Body.String(), err)
	}
	invoke(http.MethodGet, "/runs/"+strings.Repeat("b", 32), "", 404)
	invoke(http.MethodPost, "/runs", `{"requests":100,"rate_mode":"unlimited"}`, 202)
	svc.Wait()
	if current := svc.current(); current.State != "done" || current.ID == begun.ID || current.CancelRequested {
		t.Fatalf("new run was affected: %+v", current)
	}
	if len(svc.runHistory()) != 2 {
		t.Fatal("terminal runs missing from history")
	}
}

func TestCancelledRunWithFailedCleanupReportsError(t *testing.T) {
	proxy := makeFakeToxi()
	proxy.failCleanup = true
	admin := httptest.NewServer(proxy)
	defer admin.Close()
	target := httptest.NewServer(&fakeProfiles{cache: map[string]bool{}})
	defer target.Close()
	svc, err := NewWithNetwork(target.URL, target.URL, admin.URL)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := (Settings{Requests: 100, RPS: 20, Network: Network{ClientRTTMS: 40}}).defaults()
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	run, ok := svc.start(ctx, settings)
	if !ok {
		t.Fatal("start rejected")
	}
	waitForMeasuredRequest(t, ctx, svc)
	if !svc.cancelRun(run.ID) {
		t.Fatal("cancel request rejected")
	}
	svc.Wait()
	result := svc.current()
	if result.State != "error" || !result.CancelRequested || !strings.Contains(result.Error, "network cleanup failed") {
		t.Fatalf("cleanup error was hidden by cancellation: %+v", result)
	}
}

func TestHistoryBoundedAndNewestFirst(t *testing.T) {
	s := &Service{}
	for i := range maxRunHistory + 2 {
		s.run = Run{ID: fmt.Sprintf("%032x", i+1), State: "done", Series: []PhaseSeries{{Mode: "direct"}}}
		s.rememberRunLocked()
	}
	history := s.runHistory()
	if len(history) != maxRunHistory || history[0].ID != fmt.Sprintf("%032x", maxRunHistory+2) || history[0].Series != nil {
		t.Fatalf("unexpected history: %+v", history)
	}
	if _, ok := s.archivedRun(fmt.Sprintf("%032x", 1)); ok {
		t.Fatal("oldest entry retained")
	}
	if archived, ok := s.archivedRun(history[0].ID); !ok || len(archived.Series) != 1 {
		t.Fatal("archive lost interval trace")
	}
}
