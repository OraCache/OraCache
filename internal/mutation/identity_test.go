package mutation

import (
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

func TestIdentifySourceVersion(t *testing.T) {
	for _, batch := range []bool{false, true} {
		identify := func(version *int64) Request {
			t.Helper()
			put := &pb.PutRequest{Key: "profile", Version: version}
			var req proto.Message = put
			if batch {
				req = &pb.BatchPutRequest{Items: []*pb.PutRequest{put}, IdempotencyKey: new("request")}
			} else {
				put.IdempotencyKey = new("request")
			}
			id, err := Identify(req)
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		absent, zero, next := identify(nil), identify(new(int64)), identify(new(int64(1)))
		if absent.ID != zero.ID || zero.ID != next.ID || absent.Fingerprint == zero.Fingerprint || zero.Fingerprint == next.Fingerprint || zero.Fingerprint != identify(new(int64)).Fingerprint {
			t.Errorf("batch=%v: idempotency must distinguish an omitted version, zero and one, but allow a retry", batch)
		}
	}
}
