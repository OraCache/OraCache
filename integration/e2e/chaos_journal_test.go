//go:build e2e && chaos

package e2e

import (
	"context"
	"errors"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
)

type journalReadStub struct {
	pb.CacheGatewayClient
	results map[string]*pb.GetResponse
}

func (s journalReadStub) Get(_ context.Context, req *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
	resp, ok := s.results[req.GetKey()]
	if !ok {
		return nil, errors.New("unavailable")
	}
	if !req.GetHints().GetLocalOnly() || req.GetHints().GetPreferRegion() != "region-b" || req.GetRev() != 0 {
		return nil, errors.New("read must check locally served latest state")
	}
	return resp, nil
}

func TestJournalOnlyCountsUniqueConfirmedPuts(t *testing.T) {
	var j chaosJournal
	ack := &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 1, ServedBy: &pb.ServedBy{Region: "region-a"}}
	if err := j.recordPut("correct", []byte("value"), "matched", "region-a", ack, nil); err != nil {
		t.Fatal(err)
	}
	if err := j.recordPut("correct", nil, "another", "region-a", ack, nil); err == nil {
		t.Fatal("duplicate key allowed into loss denominator")
	}
	if err := j.recordPut("wrong", nil, "another", "region-b", ack, nil); err == nil {
		t.Fatal("wrong write region accepted")
	}
	if err := j.recordPut("no-revision", nil, "another", "region-a", &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK}, nil); err == nil {
		t.Fatal("missing revision accepted")
	}
	_ = j.recordPut("timeout", nil, "another", "region-a", nil, context.DeadlineExceeded)
	_ = j.recordPut("conflict", nil, "another", "region-a", &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_CONFLICT}, nil)
	got := j.summary()
	if got.Attempts != 6 || got.Confirmed != 1 || got.Unknown != 1 || got.Rejected != 1 || got.Invalid != 3 {
		t.Fatalf("write accounting: %+v", got)
	}
}

func TestJournalDistinguishesLossFromUnverifiedOrWrongData(t *testing.T) {
	var j chaosJournal
	ack := &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: 4, ServedBy: &pb.ServedBy{Region: "region-a"}}
	for _, key := range []string{"matched", "missing", "unavailable", "value", "revision", "region", "not-latest"} {
		if err := j.recordPut(key, []byte("value"), "backlog", "region-a", ack, nil); err != nil {
			t.Fatal(err)
		}
	}
	regionB := &pb.ServedBy{Region: "region-b"}
	hit := pb.GetStatus_GET_STATUS_HIT
	got := j.reconcile(t.Context(), journalReadStub{results: map[string]*pb.GetResponse{
		"matched":    {Status: hit, Rev: 4, LatestRev: 4, Data: []byte("value"), ServedBy: regionB},
		"missing":    {Status: pb.GetStatus_GET_STATUS_MISS, ServedBy: regionB},
		"value":      {Status: hit, Rev: 4, LatestRev: 4, Data: []byte("wrong"), ServedBy: regionB},
		"revision":   {Status: hit, Rev: 5, LatestRev: 5, Data: []byte("value"), ServedBy: regionB},
		"region":     {Status: pb.GetStatus_GET_STATUS_MISS, ServedBy: &pb.ServedBy{Region: "region-a"}},
		"not-latest": {Status: hit, Rev: 4, LatestRev: 5, Data: []byte("value"), ServedBy: regionB},
	}}, "region-b")
	want := chaosReadCounts{Checked: 7, Matched: 1, Missing: 1, Mismatch: 4, Unavailable: 1}
	if got.Total != want || got.ByCohort["backlog"] != want {
		t.Fatalf("reconciliation: %+v", got)
	}
}
