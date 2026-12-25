package node

import (
	"strconv"
	"time"

	"github.com/OraCache/oracache/internal/cpmetrics"
	"github.com/OraCache/oracache/internal/ttl"
	"github.com/OraCache/oracache/shardraft"
	"github.com/prometheus/client_golang/prometheus"
)

type raftMetrics struct {
	snapshotSendErrors            prometheus.Counter
	replica                       *Node
	gauges                        []*prometheus.Desc
	stages                        map[shardraft.TimingStage]prometheus.Observer
	sendErrors                    prometheus.Counter
	queueDrops, queueDroppedBytes prometheus.Counter
}

func newRaftMetrics(reg prometheus.Registerer, n *Node) *raftMetrics {
	labels := prometheus.Labels{
		"node_id": n.cfg.NodeID, "region": n.cfg.Region, "partition": strconv.FormatUint(uint64(n.cfg.ShardID), 10),
	}
	m := &raftMetrics{
		replica: n,
		gauges: []*prometheus.Desc{
			prometheus.NewDesc("oracache_raft_is_leader", "Replica reports its local role as leader.", nil, labels),
			prometheus.NewDesc("oracache_raft_is_follower", "Replica reports its local role as follower.", nil, labels),
			prometheus.NewDesc("oracache_raft_is_learner", "Running replica is a learner in its applied Raft configuration.", nil, labels),
			prometheus.NewDesc("oracache_raft_is_voter", "Running replica is a voter in its applied Raft configuration.", nil, labels),
			prometheus.NewDesc("oracache_raft_has_leader", "Replica has a leader ID in its local Raft snapshot.", nil, labels),
			prometheus.NewDesc("oracache_raft_ready", "Running replica knows a leader and has applied through its local commit index.", nil, labels),
			prometheus.NewDesc("oracache_raft_term", "Term in the local Raft snapshot.", nil, labels),
			prometheus.NewDesc("oracache_raft_commit_index", "Committed log position in the local Raft snapshot.", nil, labels),
			prometheus.NewDesc("oracache_raft_applied_index", "Applied log position in the local Raft snapshot.", nil, labels),
			prometheus.NewDesc("oracache_raft_snapshot_index", "Log position of the latest local checkpoint or installed snapshot.", nil, labels),
			prometheus.NewDesc("oracache_raft_last_index", "End of the local in-memory Raft log, including uncommitted entries.", nil, labels),
			prometheus.NewDesc("oracache_storage_keys", "Number of live keys in the local versioned Store.", nil, labels),
			prometheus.NewDesc("oracache_storage_accounted_bytes", "Bytes charged to the local Store memory budget.", nil, labels),
			prometheus.NewDesc("oracache_storage_budget_bytes", "Configured Store byte budget shared by replicas in a Raft group.", nil, labels),
		},
		queueDrops: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "oracache_raft_transport_queue_drops_total", Help: "Outbound Raft messages dropped because the local peer queue was full.", ConstLabels: labels,
		}),
		queueDroppedBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "oracache_raft_transport_queue_dropped_bytes_total", Help: "Encoded Raft bytes dropped at full peer queues, excluding streamed snapshot images.", ConstLabels: labels,
		}),
		sendErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "oracache_raft_transport_send_errors_total", Help: "Failed outbound Raft transport sends.", ConstLabels: labels,
		}),
		snapshotSendErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "oracache_raft_transport_snapshot_send_errors_total", Help: "Failed outbound Raft snapshot transport sends.", ConstLabels: labels,
		}),
	}
	durations := cpmetrics.NewDuration(prometheus.WrapRegistererWith(labels, reg),
		"oracache_raft_stage_duration_seconds", "Raft stage duration in seconds.", "stage")
	m.stages = map[shardraft.TimingStage]prometheus.Observer{
		shardraft.StageApply:      durations.WithLabelValues("apply"),
		shardraft.StageReadIndex:  durations.WithLabelValues("read_index"),
		shardraft.StageCheckpoint: durations.WithLabelValues("checkpoint"),
		shardraft.StageRestore:    durations.WithLabelValues("restore"),
	}
	reg.MustRegister(m, m.sendErrors, m.snapshotSendErrors, m.queueDrops, m.queueDroppedBytes)
	return m
}

func (m *raftMetrics) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range m.gauges {
		ch <- desc
	}
}

func (m *raftMetrics) Collect(ch chan<- prometheus.Metric) {
	s := m.replica.Status()
	stats := m.replica.Store().Stats()
	for i, value := range [...]float64{
		boolGauge(s.Running && s.Role == "StateLeader"),
		boolGauge(s.Running && s.Role == "StateFollower" && !s.IsLearner),
		boolGauge(s.Running && s.IsLearner),
		boolGauge(s.Running && s.Member),
		boolGauge(s.Running && s.LeaderID != 0),
		boolGauge(s.Ready),
		float64(s.Term), float64(s.CommitIndex), float64(s.AppliedIndex), float64(s.SnapshotIndex), float64(s.LastIndex),
		float64(stats.Keys), float64(stats.Bytes), float64(m.replica.Store().Config().MaxBytes),
	} {
		ch <- prometheus.MustNewConstMetric(m.gauges[i], prometheus.GaugeValue, value)
	}
}

func boolGauge(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func (m *raftMetrics) ObserveDuration(stage shardraft.TimingStage, duration time.Duration) {
	m.stages[stage].Observe(duration.Seconds())
}

func (m *raftMetrics) RecordSendError()         { m.sendErrors.Inc() }
func (m *raftMetrics) RecordSnapshotSendError() { m.snapshotSendErrors.Inc() }
func (m *raftMetrics) RecordQueueDrop(size int) {
	m.queueDrops.Inc()
	m.queueDroppedBytes.Add(float64(size))
}

func registerIdempotencyMetrics(reg prometheus.Registerer) func(string) {
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "oracache_idempotency_apply_total",
		Help: "Raft apply decisions for repeated IDs, ID conflicts and capacity refusals, per replica.",
	}, []string{"outcome"})
	reg.MustRegister(counter)
	for _, outcome := range []string{"replay", "key_conflict", "capacity_refused"} {
		counter.WithLabelValues(outcome)
	}
	return func(outcome string) { counter.WithLabelValues(outcome).Inc() }
}

func registerTTLBufferMetrics(reg prometheus.Registerer, b *ttl.Buffer) {
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "oracache_ttl_buffer_keys", Help: "Pending distinct read observations.",
		}, func() float64 { v, _, _ := b.ObservationStats(); return float64(v) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "oracache_ttl_buffer_dropped_total", Help: "Single read observations discarded or displaced at capacity.",
		}, func() float64 { _, v, _ := b.ObservationStats(); return float64(v) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "oracache_ttl_buffer_refused_batches_total", Help: "Incoming read observation batches refused at capacity.",
		}, func() float64 { _, _, v := b.ObservationStats(); return float64(v) }),
	)
}

func registerOutboxMetrics(reg prometheus.Registerer, n *Node) func(string) {
	cfg := n.cfg
	for _, target := range cfg.Replication.TargetRegions {
		labels := prometheus.Labels{
			"node_id": cfg.NodeID, "region": cfg.Region, "partition": strconv.FormatUint(uint64(cfg.ShardID), 10),
			"target_region": target,
		}
		reg.MustRegister(
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "oracache_replication_outbox_pending", Help: "Pending replication entries on this source replica.", ConstLabels: labels,
			}, func() float64 {
				if n.fixed != nil {
					return float64(n.fixed.outboxPending[target].Load())
				}
				return float64(n.bucketPending.Load())
			}),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "oracache_replication_outbox_limit", Help: "Maximum pending replication entries on this source replica.", ConstLabels: labels,
			}, func() float64 { return float64(cfg.Replication.OutboxLimit) }),
		)
		if cfg.BucketRouting { // Bucket routing supports at most one target.
			bucketReg := prometheus.WrapRegistererWith(labels, reg)
			rejected := prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "oracache_replication_outbox_rejections_total",
				Help: "Retryable write or transfer event batches refused during Raft apply on this replica. Counts each batch once by reason; excludes TTL scans and oversized batches.",
			}, []string{"reason"})
			bucketReg.MustRegister(rejected)
			for _, reason := range []string{"events", "bucket_bytes", "both"} {
				rejected.WithLabelValues(reason)
			}
			durations := cpmetrics.NewDuration(bucketReg, "oracache_replication_bucket_duration_seconds",
				"Source time per bucket delivery RPC or local Raft ACK call. RPC failures and insufficient applied IDs are delivery errors; retries are separate attempts.", "stage", "outcome")
			n.observeBucket = func(stage string, d time.Duration, ok bool) {
				outcome := "ok"
				if !ok {
					outcome = "error"
				}
				durations.WithLabelValues(stage, outcome).Observe(d.Seconds())
			}
			return func(reason string) { rejected.WithLabelValues(reason).Inc() }
		}
	}
	return nil
}
