//go:build e2e && chaos

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/cespare/xxhash/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var localVoters = [][]string{{"node-1", "node-2", "node-3"}, {"node-4", "node-5", "node-6"}}

type localChaos struct {
	*chaosStack
	cache      pb.CacheGatewayClient
	statusURL  string
	before     cpRoutes
	logs       []chaosJournal
	probes     []localProbe
	extraVoter string
}

func newLocalChaos(t *testing.T, slug string, partitions int) *localChaos {
	t.Helper()
	return startLocalChaos(t, slug, partitions, localOptions{})
}

func startLocalChaos(t *testing.T, slug string, partitions int, opts localOptions) *localChaos {
	t.Helper()
	r := newChaosReport(t, slug)
	dir := t.TempDir()
	f := localFixture(partitions, opts, filepath.Join(dir, "cp.json"))
	s := &localChaos{
		chaosStack: startChaosFixture(t, r, dir, f),
		logs:       make([]chaosJournal, partitions),
	}
	s.statusURL = s.endpoint("api-gateway", "9466/tcp", "http")
	s.cache = s.gateway("api-gateway", "region-a")
	waitGeo(t, s.ctx, "both routes to a leader in each partition", func(ctx context.Context) error {
		routes, err := readCPRoutes(ctx, s.http, s.statusURL+"/routes")
		if err != nil {
			return err
		}
		for p := range s.logs {
			node := routes.Write[uint32(p)].NodeID
			if !slices.Contains(localVoters[p], node) || routes.Read[uint32(p)].NodeID != node {
				return fmt.Errorf("partition %d has no confirmed leader", p)
			}
		}
		s.before = routes
		return nil
	})
	r.measure("initial_routes", s.before)
	r.phase("ready")
	if opts.learner {
		s.extraVoter = "node-4"
	}
	for p := range s.logs {
		call, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		ack, err := s.write(call, p, "seed")
		cancel()
		if err != nil || ack.GetServedBy().GetInstance() != s.before.Write[uint32(p)].NodeID {
			t.Fatalf("seed partition %d: unexpected leader or failed operation, code=%v", p, status.Code(err))
		}
		s.verify(p, "baseline")
	}
	return s
}

func (s *localChaos) canServe(p int, node string) bool {
	return slices.Contains(localVoters[p], node) || (p == 0 && s.extraVoter != "" && node == s.extraVoter)
}

func (s *localChaos) followers() []string {
	leader := s.before.Write[0].NodeID
	return slices.DeleteFunc(slices.Clone(localVoters[0]), func(id string) bool { return id == leader })
}

// Every probe has a fresh key, even following an ambiguous timeout. Assert
// the responding node belongs to the intended partition independently of hash.
func (s *localChaos) write(ctx context.Context, p int, phase string) (*pb.PutResponse, error) {
	s.t.Helper()
	j := &s.logs[p]
	var key string
	for candidate := 0; ; candidate++ {
		key = fmt.Sprintf("probe/%d/%d/%d", p, j.summary().Attempts, candidate)
		if xxhash.Sum64String(key)%uint64(len(s.logs)) == uint64(p) {
			break
		}
	}
	data := bytes.Repeat([]byte{0, 0xff, byte(p), byte(j.summary().Attempts)}, 2560)
	ack, err := s.cache.Put(ctx, &pb.PutRequest{Key: key, Data: data, ExpectedRev: proto.Uint64(0)})
	recordErr := j.recordPut(key, data, phase, "region-a", ack, err)
	s.r.measure(fmt.Sprintf("partition_%d_writes", p), j.summary())
	if recordErr != nil {
		s.t.Fatal(recordErr)
	}
	if err == nil && (ack.GetStatus() != pb.PutStatus_PUT_STATUS_OK || !s.canServe(p, ack.GetServedBy().GetInstance())) {
		s.t.Fatalf("partition %d: status=%s, served by unexpected node or rejected write", p, ack.GetStatus())
	}
	return ack, err
}

func (s *localChaos) verify(p int, phase string) {
	s.t.Helper()
	check := s.logs[p].reconcile(s.ctx, s.cache, "region-a")
	s.r.measure(fmt.Sprintf("partition_%d_%s", p, phase), check)
	if check.Total.Checked == 0 || check.Total.Checked != check.Total.Matched {
		s.t.Fatalf("partition %d: %s verification failed: %+v", p, phase, check.Total)
	}
}

type localProbe struct {
	Partition int    `json:"partition"`
	Phase     string `json:"phase"`
	OffsetMS  int64  `json:"offset_ms"`
	GetMS     int64  `json:"get_ms"`
	PutMS     int64  `json:"put_ms"`
	Get       string `json:"get"`
	Put       string `json:"put"`
}

// Start strict Get and independent Put together: a read timeout must not
// hide an outage of the write path or vice versa.
func (s *localChaos) probe(ctx context.Context, p int, phase string) (bool, bool) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	seed := s.logs[p].confirmed[0]
	start := time.Now()
	sample := localProbe{Partition: p, Phase: phase, OffsetMS: start.Sub(s.r.started).Milliseconds()}
	var read *pb.GetResponse
	var readErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		read, readErr = s.cache.Get(ctx, &pb.GetRequest{Key: seed.key})
		sample.GetMS = time.Since(start).Milliseconds()
	})
	defer wg.Wait()
	_, writeErr := s.write(ctx, p, phase)
	sample.PutMS = time.Since(start).Milliseconds()
	wg.Wait()
	sample.Get, sample.Put = status.Code(readErr).String(), status.Code(writeErr).String()
	s.probes = append(s.probes, sample)
	s.r.measure("probes", s.probes)
	for _, e := range []error{readErr, writeErr} {
		switch status.Code(e) {
		case codes.OK, codes.DeadlineExceeded, codes.Unavailable:
		default:
			s.t.Fatalf("unexpected RPC failure during %s: %s", phase, status.Code(e))
		}
	}
	if readErr == nil && (read.GetStatus() != pb.GetStatus_GET_STATUS_HIT ||
		read.GetRev() != seed.revision || read.GetLatestRev() != seed.revision ||
		sha256.Sum256(read.GetData()) != seed.digest || read.GetServedBy().GetRegion() != "region-a" ||
		read.GetServedBy().GetFailover() || !s.canServe(p, read.GetServedBy().GetInstance())) {
		s.t.Fatalf("partition %d: %s strict Get returned an incorrect response", p, phase)
	}
	return readErr == nil, writeErr == nil
}

func (s *localChaos) requireOps(p int, phase string, want bool) {
	s.t.Helper()
	gotRead, gotWrite := s.probe(s.ctx, p, phase)
	if gotRead != want || gotWrite != want {
		s.t.Fatalf("%s partition %d: Get available=%t Put available=%t, want both %t", phase, p, gotRead, gotWrite, want)
	}
}

func (s *localChaos) recover(from time.Time) {
	s.t.Helper()
	waitGeo(s.t, s.ctx, "strict read and new write through original gateway", func(ctx context.Context) error {
		read, write := s.probe(ctx, 0, "recover")
		if !read || !write {
			return fmt.Errorf("Get=%t Put=%t", read, write)
		}
		return nil
	})
	s.verify(0, "recovered")
	s.r.measure("reconciliation_ms", time.Since(from).Milliseconds())
	s.r.phase("all confirmed writes reconciled")
	// The observed interval is bounded by the first unsuccessful probe's
	// start and the first subsequent success. Don't infer a failure if none
	// was observed (e.g. a very quick leader election).
	for _, op := range []string{"get", "put"} {
		var failure int64 = -1
		for _, x := range s.probes {
			code, elapsed := x.Get, x.GetMS
			if op == "put" {
				code, elapsed = x.Put, x.PutMS
			}
			if code != codes.OK.String() && failure < 0 {
				failure = x.OffsetMS
			}
			if code == codes.OK.String() && failure >= 0 {
				s.r.measure(op+"_observed_outage_ms", x.OffsetMS+elapsed-failure)
				break
			}
		}
	}
}

func TestChaosFollowerLoss(t *testing.T) {
	var s *localChaos
	runChaosScenario(t,
		chaosStep{"трёхузловая группа с подтверждёнными записями", func() {
			s = newLocalChaos(t, "follower-loss", 1)
		}},
		chaosStep{"останавливаем одну ведомую реплику", func() {
			s.stopNodes(true, s.followers()[0])
		}},
		chaosStep{"операции через шлюз проходят и подтверждённые данные совпадают с журналом", func() {
			s.requireOps(0, "follower_down", true)
			s.verify(0, "follower_down")
		}},
	)
}

func TestChaosLeaderLoss(t *testing.T) {
	var s *localChaos
	var leader string
	runChaosScenario(t,
		chaosStep{"трёхузловая группа с подтверждёнными записями", func() {
			s = newLocalChaos(t, "leader-loss", 1)
			leader = s.before.Write[0].NodeID
		}},
		chaosStep{"останавливаем процесс текущего лидера", func() {
			s.stopNodes(true, leader)
		}},
		chaosStep{"оставшиеся реплики выбирают лидера и сохраняют подтверждённые записи", func() {
			s.recover(time.Now())
			after := waitCPRoute(t, s.ctx, s.statusURL+"/routes", leader)
			s.r.measure("final_routes", after)
			if !slices.Contains(s.followers(), after.Write[0].NodeID) || after.Revision != s.before.Revision {
				t.Fatalf("expected a surviving voter to take over without topology change: %+v", after)
			}
			s.requireOps(0, "new_leader", true)
			s.verify(0, "new_leader")
		}},
	)
}

func TestChaosQuorumLoss(t *testing.T) {
	var s *localChaos
	var resume func()
	runChaosScenario(t,
		chaosStep{"три голосующие реплики и рабочий шлюз", func() {
			s = newLocalChaos(t, "quorum-loss", 1)
		}},
		chaosStep{"приостанавливаем две ведомые реплики", func() {
			resume = s.stopNodes(false, s.followers()...)
		}},
		chaosStep{"строгие операции недоступны до возврата кворума, после которого данные сходятся с журналом", func() {
			s.requireOps(0, "no_quorum", false)
			restored := time.Now()
			resume()
			s.recover(restored)
		}},
	)
}

func TestChaosPartitionIsolation(t *testing.T) {
	var s *localChaos
	runChaosScenario(t,
		chaosStep{"две независимые группы Raft за одним шлюзом", func() {
			s = newLocalChaos(t, "partition-isolation", 2)
		}},
		chaosStep{"лишив один шард кворума, проверяем второй и останавливаем последнюю реплику первого", func() {
			s.stopNodes(true, s.followers()...)
			s.requireOps(0, "two_down", false)
			s.requireOps(1, "two_down", true)
			s.verify(1, "two_down")
			s.stopNodes(true, s.before.Write[0].NodeID)
		}},
		chaosStep{"второй шард продолжает строгие чтения и записи", func() {
			s.requireOps(0, "three_down", false)
			s.requireOps(1, "three_down", true)
			s.verify(1, "three_down")
		}},
	)
}

func TestChaosControlPlaneLoss(t *testing.T) {
	var s *localChaos
	var before float64
	var resume func()
	const refresh = "oracache_gateway_config_refresh_total"
	const last = "oracache_gateway_config_last_success_timestamp_seconds"
	errors := map[string]string{"result": "rpc_error"}
	read := func(name string, labels map[string]string) float64 {
		t.Helper()
		value, err := chaosMetric(s.ctx, s.statusURL+"/metrics", name, labels)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	waitIncrease := func(name string, labels map[string]string, baseline float64) float64 {
		t.Helper()
		var value float64
		waitGeo(t, s.ctx, name+" increase", func(ctx context.Context) error {
			var err error
			value, err = chaosMetric(ctx, s.statusURL+"/metrics", name, labels)
			if err != nil {
				return err
			}
			if value <= baseline {
				return fmt.Errorf("value %g did not exceed %g", value, baseline)
			}
			return nil
		})
		return value
	}
	runChaosScenario(t,
		chaosStep{"шлюз загрузил карту маршрутов и публикует метрики обновления", func() {
			s = newLocalChaos(t, "control-plane-loss", 1)
			before = read(refresh, errors)
		}},
		chaosStep{"приостанавливаем Control Plane", func() {
			resume = s.stopNodes(false, "cp-api")
		}},
		chaosStep{"ошибки обновления не прерывают работу кеша, а после возврата Control Plane карта снова обновляется", func() {
			s.requireOps(0, "cp_paused", true)
			after := waitIncrease(refresh, errors, before)
			s.r.measure("cp_rpc_errors_delta", after-before)
			stalled := read(last, nil)
			s.requireOps(0, "failed_refresh", true)
			s.verify(0, "failed_refresh")
			start := time.Now()
			resume()
			waitIncrease(last, nil, stalled)
			s.r.measure("cp_refresh_recovery_ms", time.Since(start).Milliseconds())
			s.requireOps(0, "cp_restored", true)
			s.verify(0, "cp_restored")
		}},
	)
}
