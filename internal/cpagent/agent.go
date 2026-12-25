// Package cpagent реализует встроенный CP Agent внутри процесса oracache-node.
//
// Агент запускает два цикла: heartbeat статусов локальных Raft-партиций раз в
// 5 секунд и config pull раз в 10 секунд (плюс немедленный pull, если ответ
// heartbeat сообщает о новой revision). Он атомарно хранит last-known-good
// конфигурацию, не блокирует запросы Data Plane и никогда не пишет в state
// machine напрямую.
package cpagent

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync/atomic"
	"time"

	controlplanev1 "github.com/OraCache/oracache/gen/controlplane/v1"
	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/cpconfig"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	DefaultHeartbeatInterval  = 5 * time.Second
	DefaultConfigPullInterval = 10 * time.Second
	DefaultRPCTimeout         = 3 * time.Second
	DefaultJitterFraction     = 0.10

	maxHeartbeatInterval = 5 * time.Minute
	maxBackoff           = 30 * time.Second
	minInterval          = time.Second
)

// StatusProvider возвращает полный snapshot локальных partition-групп ноды.
// Реализации читают локальное состояние Raft и не должны блокироваться на сети.
type StatusProvider interface {
	PartitionStatuses(ctx context.Context) ([]*controlplanev1.PartitionStatus, error)
}

// StatusProviderFunc адаптирует функцию к StatusProvider.
type StatusProviderFunc func(ctx context.Context) ([]*controlplanev1.PartitionStatus, error)

func (f StatusProviderFunc) PartitionStatuses(ctx context.Context) ([]*controlplanev1.PartitionStatus, error) {
	return f(ctx)
}

// Clock даёт таймеры и системное время. В тестах используется fake clock,
// в production — time.Timer.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// Timer повторяет подмножество *time.Timer, которое использует агент.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
func (realClock) NewTimer(d time.Duration) Timer {
	return realTimer{timer: time.NewTimer(d)}
}

type realTimer struct{ timer *time.Timer }

func (t realTimer) C() <-chan time.Time { return t.timer.C }
func (t realTimer) Stop() bool          { return t.timer.Stop() }

// Options настраивает Agent. NodeID, Region, Client и Statuses обязательны.
type Options struct {
	NodeID   string
	Region   string
	Instance string

	Client   controlplanev1.ControlPlaneAPIClient
	Statuses StatusProvider
	Holder   *cpconfig.Holder

	Clock  Clock
	Logger *slog.Logger

	HeartbeatInterval  time.Duration // <= 0: follow the CP hint
	ConfigPullInterval time.Duration
	RPCTimeout         time.Duration
	// JitterFraction задаёт разброс агентов в [0,1]. Ноль выбирает 10% по умолчанию.
	JitterFraction float64
	// DisableJitter отключает jitter для детерминированных тестов.
	DisableJitter bool
}

// Agent — встроенный CP Agent. Его нельзя копировать после первого использования.
type Agent struct {
	routes   atomic.Pointer[controlplanev1.GetConfigResponse]
	nodeID   string
	region   string
	instance string

	client   controlplanev1.ControlPlaneAPIClient
	statuses StatusProvider
	holder   *cpconfig.Holder
	clock    Clock
	log      *slog.Logger

	heartbeatInterval   time.Duration
	heartbeatFollowHint bool
	configPullInterval  time.Duration
	rpcTimeout          time.Duration
	jitterFraction      float64

	pullNow      chan struct{}
	heartbeatNow chan struct{}
}

// New проверяет options и создаёт агента. Он не выполняет I/O.
func New(opts Options) (*Agent, error) {
	if opts.NodeID == "" {
		return nil, errors.New("oracache/cpagent: node id is required")
	}
	if opts.Region == "" {
		return nil, errors.New("oracache/cpagent: region is required")
	}
	if opts.Client == nil {
		return nil, errors.New("oracache/cpagent: client is required")
	}
	if opts.Statuses == nil {
		return nil, errors.New("oracache/cpagent: status provider is required")
	}
	if opts.JitterFraction < 0 || opts.JitterFraction > 1 {
		return nil, errors.New("oracache/cpagent: jitter fraction must be in [0,1]")
	}
	if opts.Clock == nil {
		opts.Clock = realClock{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Holder == nil {
		opts.Holder = cpconfig.NewHolder()
	}
	// Неотрицательный интервал фиксируется оператором и имеет приоритет над
	// подсказкой CP API; ноль означает «следовать подсказке сервера».
	heartbeatFollowHint := opts.HeartbeatInterval <= 0
	if heartbeatFollowHint {
		opts.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if opts.ConfigPullInterval <= 0 {
		opts.ConfigPullInterval = DefaultConfigPullInterval
	}
	if opts.RPCTimeout <= 0 {
		opts.RPCTimeout = DefaultRPCTimeout
	}
	jitterFraction := opts.JitterFraction
	if jitterFraction == 0 && !opts.DisableJitter {
		jitterFraction = DefaultJitterFraction
	}
	if opts.DisableJitter {
		jitterFraction = 0
	}
	return &Agent{
		nodeID:              opts.NodeID,
		region:              opts.Region,
		instance:            opts.Instance,
		client:              opts.Client,
		statuses:            opts.Statuses,
		holder:              opts.Holder,
		clock:               opts.Clock,
		log:                 opts.Logger,
		heartbeatInterval:   opts.HeartbeatInterval,
		heartbeatFollowHint: heartbeatFollowHint,
		configPullInterval:  opts.ConfigPullInterval,
		rpcTimeout:          opts.RPCTimeout,
		jitterFraction:      jitterFraction,
		pullNow:             make(chan struct{}, 1),
		heartbeatNow:        make(chan struct{}, 1),
	}, nil
}

// Config возвращает last-known-good snapshot или nil, если он ещё не применён.
func (a *Agent) Config() *cpconfig.Config { return a.holder.Current() }

// Revision возвращает текущую известную revision конфигурации или 0.
func (a *Agent) Revision() uint64 { return a.holder.Revision() }

// TriggerHeartbeat coalesces applied membership and leadership notifications.
func (a *Agent) TriggerHeartbeat() {
	select {
	case a.heartbeatNow <- struct{}{}:
	default:
	}
}

// Run запускает циклы heartbeat и config pull и блокируется до отмены ctx.
// Ошибки CP логируются и повторяются с backoff; они не останавливают Data Plane.
// Обычно вызывается в goroutine процесса ноды.
func (a *Agent) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("oracache/cpagent: nil context")
	}
	done := make(chan struct{}, 2)
	go func() {
		a.heartbeatLoop(ctx)
		done <- struct{}{}
	}()
	go func() {
		a.pullLoop(ctx)
		done <- struct{}{}
	}()
	<-done
	<-done
	return nil
}

func (a *Agent) heartbeatLoop(ctx context.Context) {
	failures := 0
	for {
		next, err := a.sendHeartbeat(ctx)
		if ctx.Err() != nil {
			return
		}
		base := a.heartbeatInterval
		if a.heartbeatFollowHint && next > 0 {
			base = clampDuration(next, minInterval, maxHeartbeatInterval)
		}
		if err != nil {
			failures++
			a.log.WarnContext(ctx, "cp heartbeat failed",
				"node_id", a.nodeID,
				"region", a.region,
				"failures", failures,
				"error", err,
			)
		} else {
			failures = 0
		}
		delay := backoffDelay(base, failures)
		delay = jitterDelay(delay, a.jitterFraction, a.nodeID)
		if !a.waitHeartbeat(ctx, delay) {
			return
		}
	}
}

func (a *Agent) pullLoop(ctx context.Context) {
	failures := 0
	for {
		err := a.pullConfig(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			failures++
			a.log.WarnContext(ctx, "cp config pull failed",
				"node_id", a.nodeID,
				"region", a.region,
				"failures", failures,
				"error", err,
			)
		} else {
			failures = 0
		}
		delay := backoffDelay(a.configPullInterval, failures)
		delay = jitterDelay(delay, a.jitterFraction, a.nodeID)
		if !a.waitForPull(ctx, delay) {
			return
		}
	}
}

// sendHeartbeat отправляет полный snapshot и возвращает необязательный интервал,
// предложенный сервером. Возвращает ошибку, если сбор статусов или RPC не удался.
func (a *Agent) sendHeartbeat(ctx context.Context) (time.Duration, error) {
	statuses, err := a.statuses.PartitionStatuses(ctx)
	if err != nil {
		return 0, fmt.Errorf("collect local partition statuses: %w", err)
	}
	revision := a.holder.Revision()
	req := &controlplanev1.HeartbeatRequest{
		NodeId:         a.nodeID,
		Region:         a.region,
		Instance:       a.instance,
		SentAt:         timestamppb.New(a.clock.Now().UTC()),
		ConfigRevision: revision,
		Partitions:     statuses,
	}
	rpcCtx, cancel := context.WithTimeout(ctx, a.rpcTimeout)
	defer cancel()
	resp, err := a.client.ReportHeartbeat(rpcCtx, req)
	if err != nil {
		return 0, fmt.Errorf("report heartbeat: %w", err)
	}
	if resp == nil {
		return 0, errors.New("report heartbeat: empty response")
	}
	if !resp.GetAccepted() {
		return 0, errors.New("report heartbeat: rejected by CP")
	}
	if resp.GetConfigRevision() > revision {
		a.triggerPull()
	}
	if ms := resp.GetNextHeartbeatAfterMs(); ms > 0 {
		return time.Duration(ms) * time.Millisecond, nil
	}
	return 0, nil
}

// pullConfig получает и атомарно применяет новую revision конфигурации.
// Неудачный или невалидный pull сохраняет предыдущий last-known-good snapshot.
func (a *Agent) pullConfig(ctx context.Context) error {
	known := a.holder.Revision()
	req := &controlplanev1.GetConfigRequest{
		NodeId:        a.nodeID,
		KnownRevision: known,
		Kind:          controlplanev1.AgentKind_AGENT_KIND_STORAGE_NODE,
	}
	rpcCtx, cancel := context.WithTimeout(ctx, a.rpcTimeout)
	defer cancel()
	resp, err := a.client.GetConfig(rpcCtx, req)
	if err != nil {
		return fmt.Errorf("get config: %w", err)
	}
	if resp == nil {
		return errors.New("get config: empty response")
	}
	if resp.GetRevision() < known {
		return fmt.Errorf("get config: revision went backwards from %d to %d", known, resp.GetRevision())
	}
	next := a.Config()
	if resp.Config != nil || resp.Revision > known {
		if resp.Config == nil {
			return errors.New("get config: new revision without config body")
		}
		if resp.Config.Revision != resp.Revision {
			return fmt.Errorf("get config: config revision %d does not match response revision %d",
				resp.Config.Revision, resp.Revision)
		}
		next, err = cpconfig.FromProto(resp.Config)
		if err != nil {
			return fmt.Errorf("get config: invalid config: %w", err)
		}
	}
	top := resp.Topology
	if prev := a.Topology(); top.GetRevision() < prev.GetRevision() {
		top = prev
	}
	if err := next.ValidateTopology(top); err != nil {
		return err
	}
	if resp.Config != nil {
		// BucketCount is local catalog metadata. The wire format carries the
		// map separately, and its size stays fixed as the group catalog grows.
		next.BucketCount = uint32(len(top.GetTarget()))
		if err := a.holder.ApplyView(next); err != nil {
			return fmt.Errorf("get config: apply config: %w", err)
		}
		a.log.Info("cp config applied", "node_id", a.nodeID, "region", a.region, "config_revision", next.Revision)
	}
	// A membership change need not change either the catalog or bucket map.
	a.routes.Store(&controlplanev1.GetConfigResponse{Topology: top, ReplicationTargets: resp.ReplicationTargets})
	return nil
}

// Topology is the immutable bucket map from the last successful config pull.
func (a *Agent) Topology() *spb.Topology { return a.routes.Load().GetTopology() }

// ReplicationTargets returns nil until the destination reports its membership.
func (a *Agent) ReplicationTargets(group string) *controlplanev1.ReplicationTargets {
	return a.routes.Load().GetReplicationTargets()[group]
}

func (a *Agent) Refresh() { a.triggerPull() }

func (a *Agent) triggerPull() {
	select {
	case a.pullNow <- struct{}{}:
	default:
	}
}

func (a *Agent) waitHeartbeat(ctx context.Context, delay time.Duration) bool {
	timer := a.clock.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-a.heartbeatNow:
		return true
	case <-timer.C():
		return true
	}
}

func (a *Agent) waitForPull(ctx context.Context, delay time.Duration) bool {
	timer := a.clock.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-a.pullNow:
		return true
	case <-timer.C():
		return true
	}
}

func backoffDelay(base time.Duration, failures int) time.Duration {
	if failures <= 0 {
		return base
	}
	shift := failures - 1
	if shift > 5 {
		shift = 5
	}
	delay := base << shift
	if base < maxBackoff && delay > maxBackoff {
		delay = maxBackoff
	}
	return delay
}

// jitterDelay разносит агенты во времени, чтобы они не били в CP одновременно.
// Смещение детерминировано для ноды, что делает тесты и диагностику
// воспроизводимыми; для маршрутизации данных оно не используется.
func jitterDelay(base time.Duration, fraction float64, seed string) time.Duration {
	if fraction <= 0 || base <= 0 {
		return base
	}
	span := int64(float64(base) * fraction)
	if span <= 0 {
		return base
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(seed))
	offset := int64(uint64(h.Sum32())%uint64(2*span+1)) - span
	return base + time.Duration(offset)
}

func clampDuration(d, min, max time.Duration) time.Duration {
	if d < min {
		return min
	}
	if d > max {
		return max
	}
	return d
}
