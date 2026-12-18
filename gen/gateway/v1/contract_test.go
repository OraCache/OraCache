package gatewayv1

import (
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestMutationRPCsUseOptionalIdempotencyKey(t *testing.T) {
	service := File_cache_gateway_proto.Services().ByName("CacheGateway")
	if got := service.Methods().Len(); got != 5 {
		t.Errorf("CacheGateway has %d methods, want 5", got)
	}
	for _, name := range []protoreflect.Name{"Put", "Delete", "BatchPut"} {
		method := service.Methods().ByName(name)
		if method == nil {
			t.Errorf("missing RPC %s", name)
			continue
		}
		field := method.Input().Fields().ByName("idempotency_key")
		if field == nil || field.Kind() != protoreflect.StringKind || !field.HasOptionalKeyword() {
			t.Errorf("%s must accept an optional string idempotency_key", name)
		}
	}
}
