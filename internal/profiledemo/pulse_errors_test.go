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
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type failureRepo struct {
	fakePulseRepo
	readErr, writeErr error
}

func (r *failureRepo) read(ctx context.Context, id int, v view) ([]byte, error) {
	if r.readErr != nil {
		return nil, r.readErr
	}
	return r.fakePulseRepo.read(ctx, id, v)
}
func (r *failureRepo) pulseUpdate(ctx context.Context, id int, city string) error {
	if r.writeErr != nil {
		return r.writeErr
	}
	return r.fakePulseRepo.pulseUpdate(ctx, id, city)
}

type failureCache struct {
	fakeCache
	gets                      int
	getFailure                int
	getErr, putErr, deleteErr error
	unresolved                bool
}

func (c *failureCache) Get(ctx context.Context, r *pb.GetRequest, opts ...grpc.CallOption) (*pb.GetResponse, error) {
	c.gets++
	if c.gets == c.getFailure {
		return nil, c.getErr
	}
	if c.unresolved {
		return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_MISS}, nil
	}
	return c.fakeCache.Get(ctx, r, opts...)
}
func (c *failureCache) Put(ctx context.Context, r *pb.PutRequest, opts ...grpc.CallOption) (*pb.PutResponse, error) {
	if c.putErr != nil {
		return nil, c.putErr
	}
	if c.unresolved {
		return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT}, nil
	}
	return c.fakeCache.Put(ctx, r, opts...)
}
func (c *failureCache) Delete(ctx context.Context, r *pb.DeleteRequest, opts ...grpc.CallOption) (*pb.DeleteResponse, error) {
	if c.deleteErr != nil {
		return nil, c.deleteErr
	}
	return c.fakeCache.Delete(ctx, r, opts...)
}
func TestPulseDependencyFailuresRemainCountedAndSanitized(t *testing.T) {
	secret := "must-not-appear-profile-or-db-error"
	cases := []struct {
		name, method, stage, cause string
		configure                  func(*failureRepo, *failureCache)
	}{
		{"select", http.MethodGet, "db_select", "db_query_cancelled", func(r *failureRepo, _ *failureCache) { r.readErr = &pgconn.PgError{Code: "57014", Message: secret} }},
		{"update", http.MethodPut, "db_update", "db_connection", func(r *failureRepo, _ *failureCache) { r.writeErr = &pgconn.PgError{Code: "08006", Message: secret} }},
		{"get", http.MethodGet, "cache_get", "grpc_unavailable", func(_ *failureRepo, c *failureCache) {
			c.getFailure = 1
			c.getErr = status.Error(codes.Unavailable, secret)
		}},
		{"recheck", http.MethodGet, "cache_recheck", "grpc_deadline_exceeded", func(_ *failureRepo, c *failureCache) {
			c.getFailure = 2
			c.getErr = status.Error(codes.DeadlineExceeded, secret)
		}},
		{"fill", http.MethodGet, "cache_fill", "grpc_resource_exhausted", func(_ *failureRepo, c *failureCache) { c.putErr = status.Error(codes.ResourceExhausted, secret) }},
		{"invalidate", http.MethodPut, "cache_invalidate", "deadline", func(_ *failureRepo, c *failureCache) {
			c.deleteErr = fmt.Errorf("%s: %w", secret, context.DeadlineExceeded)
		}},
		{"conflict", http.MethodGet, "cache_conflict_recheck", "conflict", func(_ *failureRepo, c *failureCache) { c.unresolved = true }},
		{"unknown", http.MethodPut, "db_update", "unknown", func(r *failureRepo, _ *failureCache) { r.writeErr = errors.New(secret) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &failureRepo{fakePulseRepo: fakePulseRepo{fakeRepo: fakeRepo{city: "Paris"}}}
			c := &failureCache{fakeCache: fakeCache{values: map[string][]byte{}}}
			tc.configure(r, c)
			h := (&service{repo: r, cache: c}).handler()
			ns := "bench-00000000000000000000000000000001-cold"
			call := func(method, path string) *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
				return w
			}
			if w := call(http.MethodPost, "/pulse/prepare?namespace="+ns+"&view=basic"); w.Code != 200 {
				t.Fatal(w.Body.String())
			}
			for range 2 {
				w := call(tc.method, "/pulse/profiles/2?namespace="+ns+"&mode=cache&view=basic&measured=1")
				if w.Code != 503 || strings.Contains(w.Body.String(), secret) {
					t.Fatalf("unsanitized/reclassified error: %d %s", w.Code, w.Body.String())
				}
				c.gets = 0
			}
			w := call(http.MethodPost, "/pulse/drain?namespace="+ns)
			var a struct {
				Version string `json:"dependency_error_version"`
				Errors  []struct {
					Operation, Stage, Cause string
					Count                   int
				} `json:"dependency_errors"`
				FailedRead  int `json:"failed_read"`
				FailedWrite int `json:"failed_write"`
			}
			if e := json.Unmarshal(w.Body.Bytes(), &a); e != nil {
				t.Fatal(e)
			}
			op := "read"
			if tc.method == http.MethodPut {
				op = "write"
			}
			if w.Code != 200 || strings.Contains(w.Body.String(), secret) || a.Version != "dependency-v1" || len(a.Errors) != 1 || a.Errors[0].Stage != tc.stage || a.Errors[0].Cause != tc.cause || a.Errors[0].Count != 2 || a.Errors[0].Operation != op || a.FailedRead+a.FailedWrite != 2 {
				t.Fatalf("bad ledger: %s", w.Body.String())
			}
		})
	}
}
