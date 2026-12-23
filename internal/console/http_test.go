package console

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSameOriginRejectsCrossSiteMutations(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:4080/api/v1/data/put", nil)
	req.Header.Set("Origin", "http://attacker.invalid")
	rec := httptest.NewRecorder()
	localHTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin mutation returned %d, want 403", rec.Code)
	}
}

func TestLocalHTTPRejectsUntrustedHost(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://attacker.invalid/api/v1/snapshot", nil)
	rec := httptest.NewRecorder()
	localHTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("untrusted host returned %d, want 403", rec.Code)
	}
}

func TestHandlerMountsRegionalGRPCUIAlongsideSPA(t *testing.T) {
	server := &Server{cfg: Config{Regions: []Region{{ID: "region-a", GRPCUI: "http://grpcui:8080"}}}}
	if _, err := server.Handler(Assets(".")); err != nil {
		t.Fatalf("mount console handler: %v", err)
	}
}
