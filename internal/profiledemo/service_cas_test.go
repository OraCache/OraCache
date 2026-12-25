package profiledemo

import (
	"context"
	"strings"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc"
)

// Exercise the actual Store's tombstone and retained-revision CAS semantics
// through the profile service without a network or running cache.
type revisionCache struct {
	store     *store.Store
	gets      int
	beforeGet func(int)
	expected  *uint64
}

func (c *revisionCache) Get(_ context.Context, r *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	c.gets++
	if c.beforeGet != nil {
		c.beforeGet(c.gets)
	}
	got := c.store.Peek(r.Key, r.Rev)
	state := pb.GetStatus_GET_STATUS_MISS
	switch got.Status {
	case store.GetHit:
		state = pb.GetStatus_GET_STATUS_HIT
	case store.GetVersionNotFound:
		state = pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND
	}
	return &pb.GetResponse{Status: state, Rev: got.Version.Rev, Data: got.Version.Data, LatestRev: got.LatestRev}, nil
}

func (c *revisionCache) Put(_ context.Context, r *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	c.expected = r.ExpectedRev
	got, err := c.store.Put(r.Key, r.Data, r.ExpectedRev)
	state := pb.PutStatus_PUT_STATUS_OK
	switch got.Status {
	case store.PutConflict:
		state = pb.PutStatus_PUT_STATUS_CONFLICT
	case store.PutTooLarge:
		state = pb.PutStatus_PUT_STATUS_TOO_LARGE
	}
	return &pb.PutResponse{Status: state, Rev: got.Rev}, err
}

func (c *revisionCache) Delete(_ context.Context, r *pb.DeleteRequest, _ ...grpc.CallOption) (*pb.DeleteResponse, error) {
	state := pb.DeleteStatus_DELETE_STATUS_NOT_FOUND
	if c.store.Delete(r.Key, r.Rev) {
		state = pb.DeleteStatus_DELETE_STATUS_DELETED
	}
	return &pb.DeleteResponse{Status: state}, nil
}

func TestProfileCacheRefillUsesLatestRevisionFromMiss(t *testing.T) {
	for _, pulse := range []bool{false, true} {
		name := "manual"
		if pulse {
			name = "pulse_recheck"
		}
		t.Run(name, func(t *testing.T) {
			st, err := store.New(store.Config{})
			if err != nil {
				t.Fatal(err)
			}
			const ns = "manual"
			key := cacheKey(ns, 1, basicView)
			put := func(data string) uint64 {
				t.Helper()
				r, err := st.Put(key, []byte(data), nil)
				if err != nil || r.Status != store.PutOK {
					t.Fatalf("setup put: %+v %v", r, err)
				}
				return r.Rev
			}
			old := put(`{"id":1,"city":"retained-old"}`)
			latest := put(`{"id":1,"city":"deleted-latest"}`)
			if !st.Delete(key, latest) {
				t.Fatal("setup explicit latest delete")
			}
			if miss := st.Peek(key, 0); miss.Status != store.GetMiss || miss.LatestRev != latest {
				t.Fatalf("setup MISS: %+v", miss)
			}
			cache := &revisionCache{store: st}
			ctx := t.Context()
			var meter pulseCounts
			if pulse {
				ctx = context.WithValue(ctx, pulseKey{}, &meter)
				// Another revision is written and explicitly deleted between
				// the initial MISS and in-flight key recheck. The refreshed
				// compare revision, not the initial one, must be used.
				cache.beforeGet = func(n int) {
					if n != 2 {
						return
					}
					latest = put(`{"id":1,"city":"deleted-after-first-miss"}`)
					if !st.Delete(key, latest) {
						t.Fatal("setup recheck latest delete")
					}
				}
			}
			repo := &fakeRepo{city: "Fresh"}
			svc := &service{repo: repo, cache: cache}
			payload, source, queries, err := svc.read(ctx, 1, "cache", ns, basicView)
			if err != nil || source != "miss" || queries != 1 || !strings.Contains(string(payload), "Fresh") {
				t.Fatalf("refill did not read fresh DB value: %s %s %d %v", payload, source, queries, err)
			}
			if cache.expected == nil || *cache.expected != latest {
				t.Fatalf("CAS wrong: got %v, want latest %d", cache.expected, latest)
			}
			if got := st.Peek(key, 0); got.Status != store.GetHit || got.Version.Rev <= latest || !strings.Contains(string(got.Version.Data), "Fresh") {
				t.Fatalf("new latest missing: %+v", got)
			}
			if history := st.Peek(key, old); history.Status != store.GetHit || !strings.Contains(string(history.Version.Data), "retained-old") {
				t.Fatalf("retained history corrupted: %+v", history)
			}
			if pulse && (meter.Select != 1 || meter.Fill != 1 || meter.Get != 2) {
				t.Fatalf("unexpected Pulse counters: %+v", meter)
			}
			if repo.reads != 1 {
				t.Fatalf("DB reads=%d", repo.reads)
			}
		})
	}
}
