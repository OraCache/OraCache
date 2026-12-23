package console

import (
	"context"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
)

type echoGateway struct{ pb.CacheGatewayClient }

func (echoGateway) Put(_ context.Context, request *pb.PutRequest, _ ...grpc.CallOption) (*pb.PutResponse, error) {
	return &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: request.GetExpectedRev()}, nil
}
func (echoGateway) Get(_ context.Context, _ *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	return &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, ServedBy: &pb.ServedBy{Region: "other", Failover: true}}, nil
}
func TestCacheBridgePreservesMaximumRevision(t *testing.T) {
	result, err := invokeCache(t.Context(), echoGateway{}, "put", []byte(`{"key":"k","expected_rev":"18446744073709551615","data":"AP+A"}`))
	if err != nil {
		t.Fatal(err)
	}
	var decoded pb.PutResponse
	if err := protojson.Unmarshal(marshal(result), &decoded); err != nil {
		t.Fatal(err)
	}
	if got := decoded.GetRev(); got != 18446744073709551615 {
		t.Fatalf("revision was truncated: %d", got)
	}
}
func TestRegionalComparisonRejectsFallback(t *testing.T) {
	result := compareRegion(t.Context(), echoGateway{}, "region-a", "k")
	if result.Error == "" || result.Status != "" {
		t.Fatalf("accepted non-local result: %+v", result)
	}
}
