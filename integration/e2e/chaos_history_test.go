//go:build e2e && chaos

package e2e

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/anishathalye/porcupine"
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

type registerInput struct{ operation, value string }
type registerOutput struct{ result, value string }

// A timed-out mutation may be omitted or applied at any point from its
// invocation through the read-only suffix of the history.
var registerModel = (&porcupine.NondeterministicModel{
	Init: func() []any { return []any{""} },
	Step: func(state, input, output any) []any {
		value := state.(string)
		request := input.(registerInput)
		reply := output.(registerOutput)
		switch request.operation {
		case "put":
			if request.value != "" {
				switch reply.result {
				case "ok":
					return []any{request.value}
				case "unknown":
					return []any{value, request.value}
				}
			}
		case "delete":
			switch reply.result {
			case "unknown":
				return []any{value, ""}
			case "deleted":
				if value != "" {
					return []any{""}
				}
			case "missing":
				if value == "" {
					return []any{""}
				}
			}
		case "get":
			if reply.value == value && ((reply.result == "hit" && value != "") || (reply.result == "miss" && value == "")) {
				return []any{value}
			}
		}
		return nil
	},
}).ToModel()

func checkRegisterHistory(history []registerOp) porcupine.CheckResult {
	var lastReturn int64
	for _, op := range history {
		if op.Start < 0 || op.End < op.Start {
			return porcupine.Illegal
		}
		lastReturn = max(lastReturn, op.End)
	}
	operations := make([]porcupine.Operation, 0, len(history))
	for _, op := range history {
		end := op.End
		if op.Result == "unknown" {
			if op.Operation == "get" {
				continue
			}
			end = lastReturn
		}
		operations = append(operations, porcupine.Operation{
			Input:  registerInput{operation: op.Operation, value: op.Input},
			Output: registerOutput{result: op.Result, value: op.Value},
			Call:   op.Start,
			Return: end,
		})
	}
	return porcupine.CheckOperationsTimeout(registerModel, operations, 2*time.Second)
}

func TestChaosHistoryOracle(t *testing.T) {
	seed := registerOp{Operation: "put", Input: "seed", Result: "ok", Start: 1, End: 2}
	timeout := registerOp{Operation: "put", Input: "maybe", Result: "unknown", Start: 3, End: 4}
	first := registerOp{Operation: "get", Value: "seed", Result: "hit", Start: 5, End: 6}
	second := registerOp{Operation: "get", Value: "maybe", Result: "hit", Start: 7, End: 8}
	if checkRegisterHistory([]registerOp{seed, timeout, first, second}) != porcupine.Ok {
		t.Fatal("possible late commit rejected")
	}
	if checkRegisterHistory([]registerOp{seed, timeout, first, first}) != porcupine.Ok {
		t.Fatal("possible omitted mutation rejected")
	}
	if checkRegisterHistory([]registerOp{seed, timeout, first, {Operation: "get", Value: "fabricated", Result: "hit", Start: 7, End: 8}}) != porcupine.Illegal {
		t.Fatal("invented value passed")
	}
	del := registerOp{Operation: "delete", Result: "deleted", Start: 3, End: 4}
	if checkRegisterHistory([]registerOp{seed, del, first}) != porcupine.Illegal {
		t.Fatal("stale read after acknowledged delete passed")
	}
	if checkRegisterHistory([]registerOp{seed, del, {Operation: "get", Result: "miss", Start: 5, End: 6}}) != porcupine.Ok {
		t.Fatal("confirmed deletion rejected")
	}
	del.Result = "unknown"
	miss := registerOp{Operation: "get", Result: "miss", Start: 7, End: 8}
	if checkRegisterHistory([]registerOp{seed, del, first, miss}) != porcupine.Ok {
		t.Fatal("possible late deletion rejected")
	}
	if checkRegisterHistory([]registerOp{seed, del, miss, {Operation: "get", Result: "hit", Value: "seed", Start: 9, End: 10}}) != porcupine.Illegal {
		t.Fatal("a timed-out deletion was allowed to resurrect a key")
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
	result := checkRegisterHistory(history)
	s.r.measure("porcupine_result", string(result))
	if result != porcupine.Ok {
		s.t.Fatalf("Porcupine result for master register: %s (see register_history)", result)
	}
	s.r.phase("Porcupine confirmed the master register history")
}
