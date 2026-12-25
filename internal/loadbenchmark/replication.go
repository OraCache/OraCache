package loadbenchmark

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/partition"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	maxReplicationRequests  = 1000
	maxEvidenceIDJSONBytes  = 160
	replicationProtocol     = "route-observation-v2"
	probeInterval           = 20 * time.Millisecond
	probeDeadline           = 5 * time.Second
	probeCallDeadline       = 500 * time.Millisecond
	gatewayConnectDeadline  = 5 * time.Second
	maxPartitionKeyAttempts = 4096
)

// ReplicationPlan records the probe version and timing boundaries. The
// generator's channel connection is prepared before the timed Put/GET loop.
type ReplicationPlan struct {
	Protocol        string   `json:"protocol"`
	ShardStrategy   string   `json:"shard_strategy"`
	ConnectMS       *float64 `json:"connect_ms,omitempty"`
	PollIntervalMS  int64    `json:"poll_interval_ms"`
	SlaveDeadlineMS int64    `json:"slave_deadline_ms"`
}

type AckStats struct {
	Attempted int     `json:"attempted"`
	Success   int     `json:"success"`
	Errors    int     `json:"errors"`
	Cancelled int     `json:"cancelled,omitempty"`
	P50MS     float64 `json:"p50_ms"`
	P95MS     float64 `json:"p95_ms"`
	P99MS     float64 `json:"p99_ms"`
}
type ReplicationStats struct {
	Region     string  `json:"region"`
	Attempted  int     `json:"attempted"`
	Delivered  int     `json:"delivered"`
	Mismatches int     `json:"mismatches"`
	Timeouts   int     `json:"timeouts"`
	Cancelled  int     `json:"cancelled,omitempty"`
	P50MS      float64 `json:"p50_ms"`
	P95MS      float64 `json:"p95_ms"`
	P99MS      float64 `json:"p99_ms"`
}

// DeliveryState describes the outcome of an individual local slave verification.
type DeliveryState string

const (
	deliveryNotAttempted DeliveryState = "not_attempted"
	deliveryConfirmed    DeliveryState = "delivered"
	deliveryMismatch     DeliveryState = "mismatch"
	deliveryTimeout      DeliveryState = "timeout"
	deliveryCancelled    DeliveryState = "cancelled"
)

// DeliveryObservation preserves an actual verification outcome. ObservedMS is
// present only for a matching version/payload served locally by the slave.
type DeliveryObservation struct {
	Region        string        `json:"region"`
	State         DeliveryState `json:"state"`
	ObservedMS    *float64      `json:"observed_ms,omitempty"`
	Instance      string        `json:"instance,omitempty"`
	Revision      string        `json:"revision,omitempty"`
	ProbeAttempts int           `json:"probe_attempts"`
	Reason        string        `json:"reason,omitempty"`
}

// WriteObservation identifies a synthetic write by ordinal, not cache key or payload.
type WriteObservation struct {
	Number      int                   `json:"number"`
	PartitionID *uint32               `json:"partition_id,omitempty"`
	AckInstance string                `json:"ack_instance,omitempty"`
	AckRevision string                `json:"ack_revision,omitempty"`
	AckError    string                `json:"ack_error,omitempty"`
	AckMS       *float64              `json:"ack_ms,omitempty"`
	AckOK       bool                  `json:"ack_ok"`
	Deliveries  []DeliveryObservation `json:"deliveries"`
}

func percentiles(v []float64) (float64, float64, float64) {
	sort.Float64s(v)
	return percentile(v, 50), percentile(v, 95), percentile(v, 99)
}

// replicationKey selects a unique synthetic key per write. Fixed shards get
// round-robin coverage regardless of the run's random namespace. Dynamic
// bucket owners are not derived from partition count, so leave those keys
// unconstrained rather than claiming a planned shard.
func replicationKey(topology *Topology, namespace string, number int) (string, *uint32, error) {
	if topology.RoutingMode != routingFixed {
		return fmt.Sprintf("%s-repl-%d", namespace, number), nil, nil
	}
	count := topology.PartitionCount
	if count == 0 || count > partition.DefaultCount {
		return "", nil, fmt.Errorf("unsupported fixed partition count %d", count)
	}
	target := uint32(number) % count
	for attempt := range maxPartitionKeyAttempts {
		key := fmt.Sprintf("%s-repl-%d-%d", namespace, number, attempt)
		if partition.Of(key, count) == target {
			return key, &target, nil
		}
	}
	return "", nil, fmt.Errorf("could not select key for partition %d", target)
}

// servedByExpected checks evidence returned by Gateway against the frozen
// routing snapshot, not against an assumed leader identity (leaders may change).
func servedByExpected(topology *Topology, by *pb.ServedBy, region string, planned *uint32) bool {
	if by.GetRegion() != region || by.GetFailover() {
		return false
	}
	if planned == nil {
		return true // dynamic catalog: region/locality remain the contract
	}
	for _, r := range topology.Regions {
		if r.ID != region {
			continue
		}
		for _, shard := range r.Partitions {
			if shard.ID != *planned {
				continue
			}
			for _, replica := range shard.Replicas {
				if replica.ID != "" && replica.ID == by.GetInstance() {
					return true
				}
			}
		}
	}
	return false
}

func waitConnected(ctx context.Context, conn *grpc.ClientConn) error {
	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			return nil
		}
		if state == connectivity.Shutdown {
			return fmt.Errorf("gateway channel shut down")
		}
		if state == connectivity.Idle {
			conn.Connect()
		}
		if !conn.WaitForStateChange(ctx, state) {
			return ctx.Err()
		}
	}
}

// Limit repeated trace evidence, not actual production identifiers or routes.
// Check length before encoding to avoid allocating for oversized RPC metadata.
// Never truncate a name and risk falsely identifying a serving node.
func boundedEvidenceID(id string) bool {
	if len(id) > maxEvidenceIDJSONBytes {
		return false
	}
	encoded, err := json.Marshal(id)
	return err == nil && len(encoded) <= maxEvidenceIDJSONBytes
}

func (s *Service) replicate(ctx context.Context, settings Settings, namespace string) error {
	if settings.Requests < 1 || settings.Requests > maxReplicationRequests {
		return fmt.Errorf("replication requests must be 1–%d", maxReplicationRequests)
	}
	t := s.current().Topology
	if t == nil || !t.Ready || len(t.Regions) < 2 {
		return fmt.Errorf("replication requires at least two ready regions")
	}
	for _, r := range t.Regions {
		if !boundedEvidenceID(r.ID) {
			return fmt.Errorf("replication region identifier exceeds demo evidence limit")
		}
	}
	plan := ReplicationPlan{Protocol: replicationProtocol, ShardStrategy: "unconstrained", PollIntervalMS: probeInterval.Milliseconds(), SlaveDeadlineMS: probeDeadline.Milliseconds()}
	if t.RoutingMode == routingFixed {
		plan.ShardStrategy = "fixed_round_robin"
	}
	initialPlan := plan
	s.mu.Lock()
	s.run.ReplicationPlan = &initialPlan
	s.run.Phase = "connecting_gateways"
	s.mu.Unlock()

	clients := make(map[string]pb.CacheGatewayClient, len(t.Regions))
	connections := make(map[string]*grpc.ClientConn, len(t.Regions))
	defer func() {
		for _, conn := range connections {
			_ = conn.Close()
		}
	}()
	master := ""
	slaves := make([]string, 0, len(t.Regions)-1)
	connectStarted := time.Now()
	connectCtx, cancelConnect := context.WithTimeout(ctx, gatewayConnectDeadline)
	defer cancelConnect()
	for _, r := range t.Regions {
		gateways := s.gateways[r.ID]
		if len(gateways) == 0 {
			return fmt.Errorf("no configured gateway for %s", r.ID)
		}
		conn, err := grpc.NewClient(gateways[0].Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("create gateway channel for %s: %w", r.ID, err)
		}
		connections[r.ID] = conn
		conn.Connect()
		clients[r.ID] = pb.NewCacheGatewayClient(conn)
		if r.Role == "master" {
			master = r.ID
		} else {
			slaves = append(slaves, r.ID)
		}
	}
	if master == "" {
		return fmt.Errorf("no master region")
	}
	for _, region := range t.Regions {
		if err := waitConnected(connectCtx, connections[region.ID]); err != nil {
			return fmt.Errorf("connect gateway for %s: %w", region.ID, err)
		}
	}
	cancelConnect()
	connectMS := milliseconds(time.Since(connectStarted))
	plan.ConnectMS = &connectMS
	s.mu.Lock()
	s.run.ReplicationPlan = &plan
	s.run.Phase = "replication"
	s.mu.Unlock()

	ack := AckStats{}
	ackValues := make([]float64, 0, settings.Requests)
	results := make([]ReplicationStats, len(slaves))
	lags := make([][]float64, len(slaves))
	for i, r := range slaves {
		results[i].Region = r
		lags[i] = make([]float64, 0, settings.Requests)
	}
	for n := 0; n < settings.Requests; n++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		key, planned, err := replicationKey(t, namespace, n)
		if err != nil {
			return err
		}
		payload := []byte(key)
		ack.Attempted++
		observation := WriteObservation{Number: n + 1, PartitionID: planned, Deliveries: make([]DeliveryObservation, len(slaves))}
		for i, region := range slaves {
			observation.Deliveries[i] = DeliveryObservation{Region: region, State: deliveryNotAttempted}
		}
		start := time.Now()
		call, cancel := context.WithTimeout(ctx, probeDeadline)
		put, e := clients[master].Put(call, &pb.PutRequest{Key: key, Data: payload, Hints: &pb.RoutingHints{LocalOnly: true, PreferRegion: master}})
		cancel()
		at := time.Now()
		if e == nil {
			if boundedEvidenceID(put.GetServedBy().GetInstance()) {
				observation.AckInstance = put.GetServedBy().GetInstance()
			}
			observation.AckRevision = strconv.FormatUint(put.GetRev(), 10)
		}
		switch {
		case e != nil && ctx.Err() != nil:
			observation.AckError = "cancelled"
		case e != nil:
			observation.AckError = "rpc"
		case put.GetStatus() != pb.PutStatus_PUT_STATUS_OK:
			observation.AckError = "status"
		case !boundedEvidenceID(put.GetServedBy().GetInstance()):
			observation.AckError = "evidence_limit"
		case !servedByExpected(t, put.GetServedBy(), master, planned):
			observation.AckError = "route"
		}
		if observation.AckError == "cancelled" {
			ack.Cancelled++
		} else if observation.AckError != "" {
			ack.Errors++
		} else {
			ack.Success++
			ackMS := milliseconds(at.Sub(start))
			observation.AckOK = true
			observation.AckMS = &ackMS
			ackValues = append(ackValues, ackMS)
			var wg sync.WaitGroup
			for i, region := range slaves {
				wg.Go(func() {
					r := &results[i]
					r.Attempted++
					probe, cancel := context.WithTimeout(ctx, probeDeadline)
					defer cancel()
					for {
						delivery := &observation.Deliveries[i]
						delivery.ProbeAttempts++
						call, stop := context.WithTimeout(probe, probeCallDeadline)
						got, err := clients[region].Get(call, &pb.GetRequest{Key: key, Hints: &pb.RoutingHints{LocalOnly: true, PreferRegion: region}})
						stop()
						if err == nil && got.GetStatus() == pb.GetStatus_GET_STATUS_HIT {
							if boundedEvidenceID(got.GetServedBy().GetInstance()) {
								delivery.Instance = got.GetServedBy().GetInstance()
							}
							delivery.Revision = strconv.FormatUint(got.GetRev(), 10)
							switch {
							case !boundedEvidenceID(got.GetServedBy().GetInstance()):
								delivery.Reason = "evidence_limit"
							case !servedByExpected(t, got.GetServedBy(), region, planned):
								delivery.Reason = "route"
							case got.GetRev() != put.GetRev():
								delivery.Reason = "revision"
							case !bytes.Equal(got.GetData(), payload):
								delivery.Reason = "payload"
							}
							if delivery.Reason != "" {
								r.Mismatches++
								delivery.State = deliveryMismatch
							} else {
								r.Delivered++
								observedMS := milliseconds(time.Since(at))
								delivery.State = deliveryConfirmed
								delivery.ObservedMS = &observedMS
								lags[i] = append(lags[i], observedMS)
							}
							return
						}
						select {
						case <-probe.Done():
							if ctx.Err() != nil {
								r.Cancelled++
								delivery.State = deliveryCancelled
								delivery.Reason = "cancelled"
							} else {
								r.Timeouts++
								delivery.State = deliveryTimeout
								delivery.Reason = "deadline"
							}
							return
						case <-time.After(probeInterval):
						}
					}
				})
			}
			wg.Wait()
		}
		ack.P50MS, ack.P95MS, ack.P99MS = percentiles(ackValues)
		for i := range results {
			results[i].P50MS, results[i].P95MS, results[i].P99MS = percentiles(lags[i])
		}
		s.mu.Lock()
		a := ack
		s.run.WriteAck = &a
		s.run.ReplicationResults = append([]ReplicationStats{}, results...)
		s.run.WriteObservations = append(s.run.WriteObservations, observation)
		s.run.Completed = n + 1
		s.mu.Unlock()
	}
	// A stop during the final Put/probe is still an explicit cancellation,
	// with its observed partial outcome retained; don't overwrite it as error.
	if err := ctx.Err(); err != nil {
		return err
	}
	if ack.Errors > 0 {
		return fmt.Errorf("%d writes failed", ack.Errors)
	}
	for _, r := range results {
		if r.Timeouts > 0 || r.Mismatches > 0 {
			return fmt.Errorf("replication verification failed in %s", r.Region)
		}
	}
	return nil
}
