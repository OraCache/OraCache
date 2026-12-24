package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStandControl(t *testing.T) {
	token := strings.Repeat("a", 64)
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-OraCache-Stand-Control") != "" {
			t.Error("credential reached downstream")
		}
		w.WriteHeader(204)
	})
	for _, tc := range []struct {
		method string
		h      []string
		want   int
	}{
		{"GET", nil, 204}, {"HEAD", nil, 204}, {"POST", nil, 403}, {"POST", []string{"wrong"}, 403}, {"POST", []string{token, token}, 403}, {"POST", []string{token}, 204},
	} {
		r := httptest.NewRequest(tc.method, "http://127.0.0.1:4092/api/v1/benchmark/runs", nil)
		for _, v := range tc.h {
			r.Header.Add("X-OraCache-Stand-Control", v)
		}
		w := httptest.NewRecorder()
		standControl(next, token).ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("%s %v: got %d want %d", tc.method, tc.h, w.Code, tc.want)
		}
	}
	w := httptest.NewRecorder()
	standControl(next, "").ServeHTTP(w, httptest.NewRequest("POST", "http://127.0.0.1", nil))
	if w.Code != 204 {
		t.Fatal("unmanaged compatibility")
	}
}
