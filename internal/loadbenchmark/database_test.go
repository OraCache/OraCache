package loadbenchmark

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestManagedFixtureBoundsAndDatabaseObservation(t *testing.T) {
	for _, count := range []int{10000, 100000, 1000000} {
		cfg := Settings{Requests: 5000, Seed: 42, AccessPattern: patternUniform, ProfileCount: count}
		isLarge := false
		for _, id := range trace(cfg) {
			if id < 2 || id > count {
				t.Fatalf("outside fixture: %d / %d", id, count)
			}
			if id > 10000 {
				isLarge = true
			}
		}
		if count > 10000 && !isLarge {
			t.Fatal("larger fixture was not exercised")
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/database" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"profile_count":100000,"database_bytes":1000000,"shared_buffers_bytes":100000,"buffers_to_database_ratio":0.1}`)
	}))
	defer srv.Close()
	svc, err := New(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.ConfigureProfileCount("100000"); err != nil {
		t.Fatal(err)
	}
	d, err := svc.databaseConfig(context.Background())
	if err != nil || d.ProfileCount != 100000 || d.BuffersToDatabaseRatio != 0.1 {
		t.Fatalf("invalid observation %+v %v", d, err)
	}
	if err = svc.ConfigureProfileCount("99999"); err == nil {
		t.Fatal("unsupported fixture accepted")
	}
	if err = svc.ConfigureProfileCount("1000000"); err != nil {
		t.Fatal(err)
	}
	if _, err = svc.databaseConfig(context.Background()); err == nil {
		t.Fatal("misconfigured profile count accepted")
	}
}
