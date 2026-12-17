//go:build e2e && chaos

package e2e

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type registerOp struct {
	Operation string `json:"operation"`
	Input     string `json:"input,omitempty"`
	Value     string `json:"value,omitempty"`
	Result    string `json:"result"`
	Code      string `json:"grpc"`
	Start     int64  `json:"start_ns"`
	End       int64  `json:"end_ns"`
}

// Exact bounded single-key register oracle. A timed-out mutation may have
// committed even AFTER the RPC returned; it can be omitted or linearized
// any time from its invocation through the read-only suffix of the history.
// A timed-out read has no effects. An accepted response is never optional.
func registerLinearizable(history []registerOp) bool {
	valid := make([]registerOp, 0, len(history))
	for _, op := range history {
		switch {
		case op.Start < 0 || op.End < op.Start:
			return false
		case op.Result == "unknown" && op.Operation == "get":
			continue
		}
		valid = append(valid, op)
	}
	if len(valid) > 16 {
		return false
	}
	precede := make([]uint32, len(valid))
	var required uint32
	for i, op := range valid {
		if op.Result != "unknown" {
			required |= 1 << i
		}
		for j, before := range valid {
			if before.Result != "unknown" && before.End < op.Start {
				precede[i] |= 1 << j
			}
		}
	}
	type state struct {
		done  uint32
		value string
	}
	memo := map[state]bool{}
	var visit func(state) bool
	visit = func(at state) bool {
		if at.done&required == required {
			return true
		}
		if memo[at] {
			return false
		}
		memo[at] = true
		for i, op := range valid {
			bit := uint32(1) << i
			if at.done&bit != 0 || precede[i]&^at.done != 0 {
				continue
			}
			next := state{at.done | bit, at.value}
			switch op.Operation {
			case "put":
				if (op.Result != "ok" && op.Result != "unknown") || op.Input == "" {
					continue
				}
				next.value = op.Input
			case "get":
				if (op.Result != "hit" && op.Result != "miss") || (at.value == "") != (op.Result == "miss") || op.Value != at.value {
					continue
				}
			case "delete":
				if op.Result != "unknown" && ((op.Result != "deleted" && op.Result != "missing") || (at.value == "") != (op.Result == "missing")) {
					continue
				}
				next.value = ""
			default:
				continue
			}
			if visit(next) {
				return true
			}
		}
		return false
	}
	return visit(state{})
}

func TestChaosHistoryOracle(t *testing.T) {
	seed := registerOp{Operation: "put", Input: "seed", Result: "ok", Start: 1, End: 2}
	timeout := registerOp{Operation: "put", Input: "maybe", Result: "unknown", Start: 3, End: 4}
	first := registerOp{Operation: "get", Value: "seed", Result: "hit", Start: 5, End: 6}
	second := registerOp{Operation: "get", Value: "maybe", Result: "hit", Start: 7, End: 8}
	if !registerLinearizable([]registerOp{seed, timeout, first, second}) {
		t.Fatal("possible late commit rejected")
	}
	if !registerLinearizable([]registerOp{seed, timeout, first, first}) {
		t.Fatal("possible omitted mutation rejected")
	}
	if registerLinearizable([]registerOp{seed, timeout, first, {Operation: "get", Value: "fabricated", Result: "hit", Start: 7, End: 8}}) {
		t.Fatal("invented value passed")
	}
	del := registerOp{Operation: "delete", Result: "deleted", Start: 3, End: 4}
	if registerLinearizable([]registerOp{seed, del, first}) {
		t.Fatal("stale read after acknowledged delete passed")
	}
	if !registerLinearizable([]registerOp{seed, del, {Operation: "get", Result: "miss", Start: 5, End: 6}}) {
		t.Fatal("confirmed deletion rejected")
	}
}

func (s *localChaos) exerciseRegister(phase string) []registerOp {
	s.t.Helper()
	key := "history/" + uuid.NewString()
	return exerciseRegister(s.ctx, s.cache, key, s.r.started, phase)
}

func exerciseRegister(ctx context.Context, api pb.CacheGatewayClient, key string, from time.Time, phase string) []registerOp {
	perform := func(operation, input string) registerOp {
		ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()
		op := registerOp{Operation: operation, Input: input, Start: time.Since(from).Nanoseconds()}
		var err error
		var served *pb.ServedBy
		switch operation {
		case "put":
			var out *pb.PutResponse
			out, err = api.Put(ctx, &pb.PutRequest{Key: key, Data: []byte(input)})
			if out.GetStatus() == pb.PutStatus_PUT_STATUS_OK && out.GetRev() != 0 {
				op.Result = "ok"
			}
			served = out.GetServedBy()
		case "get":
			var out *pb.GetResponse
			out, err = api.Get(ctx, &pb.GetRequest{Key: key, Hints: &pb.RoutingHints{LocalOnly: true, PreferRegion: "region-a"}})
			switch out.GetStatus() {
			case pb.GetStatus_GET_STATUS_HIT:
				if out.GetRev() != 0 && out.GetRev() == out.GetLatestRev() {
					op.Result, op.Value = "hit", string(out.GetData())
				}
			case pb.GetStatus_GET_STATUS_MISS:
				op.Result = "miss"
			}
			served = out.GetServedBy()
		case "delete":
			var out *pb.DeleteResponse
			out, err = api.Delete(ctx, &pb.DeleteRequest{Key: key})
			switch out.GetStatus() {
			case pb.DeleteStatus_DELETE_STATUS_DELETED:
				op.Result = "deleted"
			case pb.DeleteStatus_DELETE_STATUS_NOT_FOUND:
				op.Result = "missing"
			}
			served = out.GetServedBy()
		}
		op.End = time.Since(from).Nanoseconds()
		code := status.Code(err)
		op.Code = code.String()
		if code == codes.DeadlineExceeded || code == codes.Unavailable || code == codes.Canceled {
			op.Result = "unknown"
		} else if err != nil || served.GetRegion() != "region-a" || served.GetFailover() || op.Result == "" {
			op.Result = "invalid"
		}
		return op
	}
	var history [11]registerOp
	history[0] = perform("put", phase+"-seed")
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, ops := range [][]string{{"put", "get", "delete"}, {"get", "delete", "put"}, {"delete", "put", "get"}} {
		wg.Go(func() {
			<-start
			for j, op := range ops {
				var input string
				if op == "put" {
					input = fmt.Sprintf("%s-%d-%d", phase, i, j)
				}
				history[1+i*3+j] = perform(op, input)
			}
		})
	}
	close(start)
	wg.Wait()
	history[10] = perform("get", "")
	return history[:]
}

func (s *localChaos) recordRegisterHistory(history []registerOp) {
	s.t.Helper()
	s.r.measure("register_history", history)
	known := map[string]int{}
	for _, op := range history {
		if op.Result == "invalid" {
			s.t.Fatalf("invalid register operation: %+v", op)
		}
		if op.Result != "unknown" {
			known[op.Operation]++
		}
	}
	if known["put"] == 0 || known["get"] == 0 || known["delete"] == 0 || history[len(history)-1].Result == "unknown" {
		s.t.Fatalf("not enough confirmed observations in register history: %+v", known)
	}
	if !registerLinearizable(history) {
		s.t.Fatal("master history is not linearizable; see register_history")
	}
	s.r.phase("bounded master history is linearizable; uncertain writes were modeled as pending")
}
