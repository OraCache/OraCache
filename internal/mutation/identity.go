// Package mutation defines the idempotency_v1 identity shared by both FSMs.
package mutation

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const RetentionSeconds = 300

// One extra logical second covers the tick in progress at apply time.
func ExpiresAt(clock uint64) uint64 { return clock + RetentionSeconds + 1 }

// A retry may carry a new leader-assigned deadline. Only the original
// client request contributes to its fingerprint.
func UnwrapTTL(req proto.Message) (proto.Message, int64) {
	switch r := req.(type) {
	case *spb.PutWithExpirationRequest:
		return r.GetRequest(), r.GetExpiresAtUnixMs()
	case *spb.BatchPutWithExpirationRequest:
		return r.GetRequest(), r.GetExpiresAtUnixMs()
	default:
		return req, 0
	}
}

type writeKind byte

const (
	protectedPut writeKind = 1 + iota
	protectedDelete
	protectedBatchPut
)

// Includes the JSON map key (hex SHA-256), fixed fields, worst-case digest
// encoding and base64 expansion of the complete protobuf response.
func RecordCost(responseBytes int) int64 {
	return 320 + int64(4*((responseBytes+2)/3))
}

func canonicalPut(r *pb.PutRequest) *pb.PutRequest {
	return &pb.PutRequest{Key: r.Key, Data: r.Data, ExpectedRev: r.ExpectedRev, Version: r.Version}
}

type Request struct {
	ID          string
	Fingerprint [sha256.Size]byte
	Reply       proto.Message
	MaxResponse int
	Puts        []*pb.PutRequest
	Delete      *pb.DeleteRequest
}

func Identify(req proto.Message) (Request, error) {
	var key string
	var canonical, reply proto.Message
	var kind writeKind
	var puts []*pb.PutRequest
	var deletion *pb.DeleteRequest
	var maxResponse int
	switch r := req.(type) {
	case *pb.PutRequest:
		key, kind = r.GetIdempotencyKey(), protectedPut
		canonical, reply = canonicalPut(r), &pb.PutResponse{}
		puts, maxResponse = []*pb.PutRequest{r}, 13
	case *pb.DeleteRequest:
		key, kind = r.GetIdempotencyKey(), protectedDelete
		deletion = &pb.DeleteRequest{Key: r.Key, Rev: r.Rev}
		canonical, reply, maxResponse = deletion, &pb.DeleteResponse{}, 2
	case *pb.BatchPutRequest:
		key, kind, puts = r.GetIdempotencyKey(), protectedBatchPut, r.Items
		items := make([]*pb.PutRequest, len(puts))
		for i, item := range puts {
			items[i] = canonicalPut(item)
		}
		canonical, reply, maxResponse = &pb.BatchPutRequest{Items: items}, &pb.BatchPutResponse{}, 15*len(items)
	default:
		return Request{}, errors.New("unknown idempotent command")
	}
	payload, err := proto.Marshal(canonical)
	if err != nil {
		return Request{}, err
	}
	fingerprint := sha256.Sum256(append(payload, byte(kind)))
	id := sha256.Sum256([]byte(key))
	idHex := hex.EncodeToString(id[:])
	return Request{ID: idHex, Fingerprint: fingerprint, Reply: reply, MaxResponse: maxResponse, Puts: puts, Delete: deletion}, nil
}

func Reused() error {
	s, err := status.New(codes.AlreadyExists, "idempotency key already used").WithDetails(&errdetails.ErrorInfo{Reason: "IDEMPOTENCY_KEY_REUSED", Domain: "oracache"})
	if err != nil {
		return err
	}
	return s.Err()
}
