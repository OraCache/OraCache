package loadbenchmark

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	stressProtocol         = "native-grpc-bounded-v3"
	stressProtocolV2       = "native-grpc-open-loop-v2"
	stressProtocolV1       = "native-grpc-open-loop-v1"
	stressMaxOffers        = 900000
	stressLegacyMaxOffers  = 315000
	stressReadMax          = 20000
	stressWriteMax         = 10000
	stressLegacyWriteMax   = 2000
	stressReadConcurrency  = 256
	stressWriteConcurrency = 64
	stressMaxDuration      = 30
	stressKeyPool          = 128
	stressTick             = time.Millisecond
	stressSchedulingGrace  = 5 * time.Millisecond
	stressRPCDeadline      = 2 * time.Second
	stressPrepareDeadline  = 45 * time.Second
	stressMaxWindows       = stressMaxDuration + 4
	stressHistogramBins    = 192
	stressExactLatency     = "exact-nearest-rank"
	stressHistogramLatency = "histogram-upper-bound-v1"
)

// StressSettings describes independent bounded native GET and PUT streams.
type StressSettings struct {
	AutoConcurrency  bool     `json:"auto_concurrency,omitempty"`
	SaturateRead     bool     `json:"saturate_read,omitempty"`
	SaturateWrite    bool     `json:"saturate_write,omitempty"`
	ReadRPS          int      `json:"read_rps"`
	WriteRPS         int      `json:"write_rps"`
	DurationSec      int      `json:"duration_sec"`
	ReadConcurrency  int      `json:"read_concurrency"`
	WriteConcurrency int      `json:"write_concurrency"`
	ReadRegions      []string `json:"read_regions"`
	PayloadBytes     int      `json:"payload_bytes"`
}

func (s StressSettings) readEnabled() bool  { return s.ReadRPS > 0 || s.SaturateRead }
func (s StressSettings) writeEnabled() bool { return s.WriteRPS > 0 || s.SaturateWrite }
func (s StressSettings) saturating() bool   { return s.SaturateRead || s.SaturateWrite }
func (s StressSettings) fixedPlanned() int  { return (s.ReadRPS + s.WriteRPS) * s.DurationSec }

// Max-mode progress is elapsed offer time, not an imaginary request target.
func (s StressSettings) planned() int {
	if s.saturating() {
		return s.DurationSec * 1000
	}
	return s.fixedPlanned()
}
func (s StressSettings) progressUnit() string {
	if s.saturating() {
		return "milliseconds"
	}
	return "requests"
}
func stressOpMode(rate int, saturation bool) string {
	if saturation {
		return "saturation"
	}
	if rate > 0 {
		return "fixed"
	}
	return "disabled"
}
func stressLatencyMethod(saturation bool) string {
	if saturation {
		return stressHistogramLatency
	}
	return stressExactLatency
}
func normalizeStress(s Settings) (Settings, error) {
	if s.Stress == nil {
		return Settings{}, errors.New("stress settings required")
	}
	v := *s.Stress
	if v.ReadRPS < 0 || v.ReadRPS > stressReadMax || v.WriteRPS < 0 || v.WriteRPS > stressWriteMax || (!v.readEnabled() && !v.writeEnabled()) || (v.SaturateRead && v.ReadRPS != 0) || (v.SaturateWrite && v.WriteRPS != 0) || v.DurationSec < 1 || v.DurationSec > stressMaxDuration || v.fixedPlanned() > stressMaxOffers || v.PayloadBytes < 64 || v.PayloadBytes > 4096 {
		return Settings{}, errors.New("stress rates, duration, payload or total offers outside bounds")
	}
	if v.AutoConcurrency {
		if v.readEnabled() {
			v.ReadConcurrency = stressReadConcurrency
		}
		if v.writeEnabled() {
			v.WriteConcurrency = stressWriteConcurrency
		}
	}
	if v.ReadConcurrency < 0 || v.ReadConcurrency > stressReadConcurrency || v.WriteConcurrency < 0 || v.WriteConcurrency > stressWriteConcurrency || (v.readEnabled() && v.ReadConcurrency == 0) || (v.writeEnabled() && v.WriteConcurrency == 0) {
		return Settings{}, errors.New("stress concurrency outside bounds")
	}
	if !v.readEnabled() {
		v.ReadConcurrency = 0
		if len(v.ReadRegions) > 0 {
			return Settings{}, errors.New("write-only stress must not select read regions")
		}
	}
	if !v.writeEnabled() {
		v.WriteConcurrency = 0
	}
	if (v.readEnabled() && len(v.ReadRegions) == 0) || len(v.ReadRegions) > 4 {
		return Settings{}, errors.New("select 1–4 read regions")
	}
	v.ReadRegions = slices.Clone(v.ReadRegions)
	slices.Sort(v.ReadRegions)
	for i, region := range v.ReadRegions {
		if region == "" || len(region) > 128 || (i > 0 && v.ReadRegions[i-1] == region) {
			return Settings{}, errors.New("invalid or duplicate read region")
		}
	}
	if v.ReadRegions == nil {
		v.ReadRegions = []string{}
	}
	if s.Network.ClientRTTMS != 0 || s.Network.CacheRTTMS != 0 || s.Network.DBRTTMS != 0 {
		return Settings{}, errors.New("native stress bypasses HTTP network proxies; RTT must be zero")
	}
	for _, rtt := range s.Network.ReplicationRTTMS {
		if rtt != 0 {
			return Settings{}, errors.New("native stress requires zero replication RTT")
		}
	}
	// This scenario does not use HTTP profile settings or replication write count.
	return Settings{Scenario: "stress", Stress: &v, Network: s.Network, RateMode: rateFixed}, nil
}

// StressOpStats records offered, dispatched and terminal RPC outcomes. A
// cache MISS is a failed integrity observation, not a successful GET.
type StressOpStats struct {
	Mode            string         `json:"mode,omitempty"`
	LatencyMethod   string         `json:"latency_method,omitempty"`
	TargetRPS       int            `json:"target_rps"`
	Scheduled       int            `json:"scheduled"`
	Started         int            `json:"started"`
	Success         int            `json:"success"`
	Errors          int            `json:"errors"`
	Cancelled       int            `json:"cancelled"`
	Dropped         int            `json:"dropped"`
	LateDropped     int            `json:"late_dropped"`
	CapacityDropped int            `json:"capacity_dropped"`
	NotScheduled    int            `json:"not_scheduled"`
	InFlight        int            `json:"in_flight,omitempty"`
	CompletedRPS    float64        `json:"completed_rps"`
	SuccessRPS      float64        `json:"success_rps"`
	P50MS           float64        `json:"p50_ms"`
	P95MS           float64        `json:"p95_ms"`
	P99MS           float64        `json:"p99_ms"`
	Misses          int            `json:"misses"`
	ErrorCodes      map[string]int `json:"error_codes,omitempty"`
}

// StressWindowOp counts starts/drops in their offer interval and completions in
// their completion interval. Only successful RPCs contribute to p95.
type StressWindowOp struct {
	Started         int     `json:"started"`
	Success         int     `json:"success"`
	Errors          int     `json:"errors"`
	Cancelled       int     `json:"cancelled"`
	Dropped         int     `json:"dropped"`
	LateDropped     int     `json:"late_dropped"`
	CapacityDropped int     `json:"capacity_dropped"`
	P95MS           float64 `json:"p95_ms"`
}

// StressWindow is a one-second completion window (last interval may be partial).
type StressWindow struct {
	StartMS float64        `json:"start_ms"`
	EndMS   float64        `json:"end_ms"`
	Read    StressWindowOp `json:"read"`
	Write   StressWindowOp `json:"write"`
}

// StressSummary includes preparation and actual offer/drain timing boundaries.
type StressSummary struct {
	Protocol     string         `json:"protocol"`
	ProgressUnit string         `json:"progress_unit,omitempty"`
	WriteRegion  string         `json:"write_region"`
	ReadRegions  []string       `json:"read_regions"`
	PrepareMS    float64        `json:"prepare_ms"`
	ElapsedMS    float64        `json:"elapsed_ms"`
	OfferedMS    float64        `json:"offered_ms"`
	Read         StressOpStats  `json:"read"`
	Write        StressOpStats  `json:"write"`
	Windows      []StressWindow `json:"windows"`
}

func emptyStress(s StressSettings) *StressSummary {
	return &StressSummary{Protocol: stressProtocol, ProgressUnit: s.progressUnit(), ReadRegions: slices.Clone(s.ReadRegions),
		Read:  StressOpStats{Mode: stressOpMode(s.ReadRPS, s.SaturateRead), LatencyMethod: stressLatencyMethod(s.SaturateRead), TargetRPS: s.ReadRPS, NotScheduled: s.ReadRPS * s.DurationSec},
		Write: StressOpStats{Mode: stressOpMode(s.WriteRPS, s.SaturateWrite), LatencyMethod: stressLatencyMethod(s.SaturateWrite), TargetRPS: s.WriteRPS, NotScheduled: s.WriteRPS * s.DurationSec}, Windows: []StressWindow{}}
}

type stressKey struct {
	key       string
	partition *uint32
	data      []byte
	rev       uint64
}
type stressClient struct {
	region string
	client pb.CacheGatewayClient
	hints  *pb.RoutingHints
}
type stressOutcome struct {
	latency         float64
	errorCode       string
	cancelled, miss bool
}
type stressRPC func(context.Context, int) stressOutcome

func stressKeys(t *Topology, ns string, size int) ([]stressKey, error) {
	keys := make([]stressKey, stressKeyPool)
	for i := range keys {
		key, shard, err := replicationKey(t, ns, i)
		if err != nil {
			return nil, err
		}
		data := make([]byte, size)
		binary.BigEndian.PutUint64(data, uint64(i))
		copy(data[8:], key)
		keys[i] = stressKey{key: key, partition: shard, data: data}
	}
	return keys, nil
}
func stressPut(ctx context.Context, t *Topology, c stressClient, k stressKey, data []byte) (uint64, error) {
	put, err := c.client.Put(ctx, &pb.PutRequest{Key: k.key, Data: data, Hints: c.hints})
	if err != nil {
		return 0, err
	}
	if put.GetStatus() != pb.PutStatus_PUT_STATUS_OK || put.GetRev() == 0 || !servedByExpected(t, put.GetServedBy(), c.region, k.partition) {
		return 0, errors.New("stress PUT did not confirm local write")
	}
	return put.GetRev(), nil
}
func stressRead(ctx context.Context, t *Topology, c stressClient, k stressKey) stressOutcome {
	started := time.Now()
	call, cancel := context.WithTimeout(ctx, stressRPCDeadline)
	defer cancel()
	response, err := c.client.Get(call, &pb.GetRequest{Key: k.key, Hints: c.hints})
	elapsed := milliseconds(time.Since(started))
	if err != nil {
		return stressOutcome{errorCode: status.Code(err).String(), cancelled: ctx.Err() != nil}
	}
	if !servedByExpected(t, response.GetServedBy(), c.region, k.partition) {
		return stressOutcome{errorCode: "route"}
	}
	if response.GetStatus() == pb.GetStatus_GET_STATUS_MISS {
		return stressOutcome{errorCode: "miss", miss: true}
	}
	if response.GetStatus() != pb.GetStatus_GET_STATUS_HIT {
		return stressOutcome{errorCode: "status"}
	}
	if response.GetRev() != k.rev || !bytes.Equal(response.GetData(), k.data) {
		return stressOutcome{errorCode: "payload_or_revision"}
	}
	return stressOutcome{latency: elapsed}
}
func stressWrite(ctx context.Context, t *Topology, c stressClient, k stressKey, n int) stressOutcome {
	data := slices.Clone(k.data)
	binary.BigEndian.PutUint64(data, uint64(n)+1)
	started := time.Now()
	call, cancel := context.WithTimeout(ctx, stressRPCDeadline)
	defer cancel()
	response, err := c.client.Put(call, &pb.PutRequest{Key: k.key, Data: data, Hints: c.hints})
	elapsed := milliseconds(time.Since(started))
	if err != nil {
		return stressOutcome{errorCode: status.Code(err).String(), cancelled: ctx.Err() != nil}
	}
	if response.GetStatus() != pb.PutStatus_PUT_STATUS_OK || response.GetRev() == 0 {
		return stressOutcome{errorCode: "status"}
	}
	if !servedByExpected(t, response.GetServedBy(), c.region, k.partition) {
		return stressOutcome{errorCode: "route"}
	}
	return stressOutcome{latency: elapsed}
}

// Connect and prepare bounded read keys before timing. The gateway API exposes
// no Put TTL; these synthetic names use the deployment's configured retention.
func (s *Service) stress(ctx context.Context, v StressSettings, ns string) error {
	t := s.current().Topology
	if t == nil || !t.Ready {
		return errors.New("stress requires ready topology")
	}
	prepStart := time.Now()
	prep, cancel := context.WithTimeout(ctx, stressPrepareDeadline)
	defer cancel()
	master := ""
	known := map[string]bool{}
	for _, r := range t.Regions {
		known[r.ID] = true
		if r.Role == "master" {
			master = r.ID
		}
	}
	if master == "" {
		return errors.New("stress requires master region")
	}
	wanted := map[string]bool{master: true}
	for _, r := range v.ReadRegions {
		if !known[r] {
			return errors.New("stress read region unavailable")
		}
		wanted[r] = true
	}
	clients := map[string][]stressClient{}
	var connections []*grpc.ClientConn
	defer func() {
		for _, c := range connections {
			_ = c.Close()
		}
	}()
	for _, r := range t.Regions {
		if !wanted[r.ID] {
			continue
		}
		for _, gw := range s.gateways[r.ID] {
			conn, err := grpc.NewClient(gw.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return fmt.Errorf("stress gateway: %w", err)
			}
			connections = append(connections, conn)
			conn.Connect()
			clients[r.ID] = append(clients[r.ID], stressClient{r.ID, pb.NewCacheGatewayClient(conn), &pb.RoutingHints{LocalOnly: true, PreferRegion: r.ID}})
		}
		if len(clients[r.ID]) == 0 {
			return errors.New("stress gateway unavailable")
		}
	}
	for _, c := range connections {
		if err := waitConnected(prep, c); err != nil {
			return fmt.Errorf("stress connect: %w", err)
		}
	}
	var readKeys, writeKeys []stressKey
	if v.readEnabled() {
		var err error
		readKeys, err = stressKeys(t, ns+"-read", v.PayloadBytes)
		if err != nil {
			return err
		}
		for i := range readKeys {
			call, stop := context.WithTimeout(prep, stressRPCDeadline)
			rev, err := stressPut(call, t, clients[master][i%len(clients[master])], readKeys[i], readKeys[i].data)
			stop()
			if err != nil {
				return fmt.Errorf("stress prepare read key: %w", err)
			}
			readKeys[i].rev = rev
		}
		for _, r := range v.ReadRegions {
			for i, k := range readKeys {
				for {
					result := stressRead(prep, t, clients[r][i%len(clients[r])], k)
					if result.errorCode == "" {
						break
					}
					if result.errorCode == "payload_or_revision" || result.errorCode == "route" {
						return fmt.Errorf("stress prepare read integrity: %s", result.errorCode)
					}
					select {
					case <-prep.Done():
						return fmt.Errorf("stress prepare read readiness: %w", prep.Err())
					case <-time.After(probeInterval):
					}
				}
			}
		}
	}
	if v.writeEnabled() {
		var err error
		writeKeys, err = stressKeys(t, ns+"-write", v.PayloadBytes)
		if err != nil {
			return err
		}
	}
	cancel()
	read := func(ctx context.Context, n int) stressOutcome {
		region := v.ReadRegions[n%len(v.ReadRegions)]
		cs := clients[region]
		return stressRead(ctx, t, cs[n/len(v.ReadRegions)%len(cs)], readKeys[n/len(v.ReadRegions)%len(readKeys)])
	}
	write := func(ctx context.Context, n int) stressOutcome {
		cs := clients[master]
		return stressWrite(ctx, t, cs[n%len(cs)], writeKeys[n%len(writeKeys)], n)
	}
	summary := emptyStress(v)
	summary.WriteRegion = master
	summary.PrepareMS = milliseconds(time.Since(prepStart))
	s.mu.Lock()
	s.run.Phase = "stress"
	s.run.Stress = summary
	s.mu.Unlock()
	return runStress(ctx, v, *summary, read, write, func(next *StressSummary) {
		s.mu.Lock()
		s.run.Stress = next
		if v.saturating() {
			s.run.Completed = min(v.planned(), int(next.OfferedMS))
		} else {
			s.run.Completed = next.Read.Scheduled + next.Write.Scheduled
		}
		s.mu.Unlock()
	})
}

// A maximum-rate stream may complete an unbounded number of requests relative
// to the fixed plan. Retain only compact, deterministic 10%-wide logarithmic
// latency buckets; the represented quantile is the inclusive upper bound,
// never a claim of exact nearest-rank latency. No allocation per observation.
var stressLatencyBounds = func() [stressHistogramBins]float64 {
	var bounds [stressHistogramBins]float64
	for i := range bounds {
		bounds[i] = 0.001 * math.Pow(1.1, float64(i))
	}
	return bounds
}()

type stressHistogram struct {
	counts  [stressHistogramBins]uint64
	total   uint64
	maximum float64
}

func (h *stressHistogram) add(ms float64) {
	i := sort.SearchFloat64s(stressLatencyBounds[:], ms)
	i = min(i, stressHistogramBins-1)
	h.counts[i]++
	h.total++
	h.maximum = max(h.maximum, ms)
}
func (h *stressHistogram) percentile(p int) float64 {
	if h.total == 0 {
		return 0
	}
	rank := (h.total*uint64(p) + 99) / 100
	var count uint64
	for i, n := range h.counts {
		count += n
		if count >= rank {
			if i == stressHistogramBins-1 {
				return h.maximum
			}
			return min(h.maximum, stressLatencyBounds[i])
		}
	}
	return h.maximum
}
func (h *stressHistogram) quantiles() (float64, float64, float64) {
	return h.percentile(50), h.percentile(95), h.percentile(99)
}

type stressSeries struct {
	saturated        bool
	nextNumber       int
	histogram        stressHistogram
	windowHistograms [stressMaxWindows]stressHistogram
	workers          int
	spawn            func()
	stats            StressOpStats
	values           []float64
	windows          [stressMaxWindows]StressWindowOp
	windowValues     [stressMaxWindows][]float64
	jobs             chan stressJob
	capacity         int
}
type stressJob struct{ number, window int }

type stressCollector struct {
	mu           sync.Mutex
	read, write  stressSeries
	start        time.Time
	deadline     time.Time
	offerClosed  bool
	offerElapsed time.Duration
}

func windowIndex(elapsed time.Duration) int {
	return min(stressMaxWindows-1, max(0, int(elapsed/time.Second)))
}
func scheduledThrough(elapsed time.Duration, rate, planned int) int {
	if elapsed < 0 || rate == 0 {
		return 0
	}
	return min(planned, 1+int(elapsed.Nanoseconds()*int64(rate)/int64(time.Second)))
}
func (c *stressCollector) offer(series *stressSeries, due, eligible int, elapsed time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	index := windowIndex(elapsed)
	w := &series.windows[index]
	count := due - series.stats.Scheduled
	if count <= 0 {
		return
	}
	series.stats.Scheduled = due
	skipped := max(0, count-eligible)
	series.stats.Dropped += skipped
	series.stats.LateDropped += skipped
	w.Dropped += skipped
	w.LateDropped += skipped
	for i := due - count + skipped; i < due; i++ {
		// Reserve one of the fixed workers before dispatch. The mailbox is
		// bounded by that same capacity, not an additional waiting queue.
		a := &series.stats
		if !time.Now().Before(c.deadline) {
			a.Dropped++
			a.LateDropped++
			w.Dropped++
			w.LateDropped++
			continue
		}
		if a.Started-a.Success-a.Errors-a.Cancelled >= series.capacity {
			a.Dropped++
			a.CapacityDropped++
			w.Dropped++
			w.CapacityDropped++
			continue
		}
		if series.spawn != nil && a.Started-a.Success-a.Errors-a.Cancelled >= series.workers && series.workers < series.capacity {
			series.workers++
			series.spawn()
		}
		series.jobs <- stressJob{i, index}
		a.Started++
		w.Started++
	}
}
func (c *stressCollector) worker(ctx context.Context, series *stressSeries, call stressRPC) {
	for job := range series.jobs {
		// A reserved worker can be scheduled late by the OS. Never issue a
		// new RPC after the offer deadline, and undo the reservation as late.
		if !time.Now().Before(c.deadline) {
			c.mu.Lock()
			series.stats.Started--
			series.stats.Dropped++
			series.stats.LateDropped++
			window := &series.windows[job.window]
			window.Started--
			window.Dropped++
			window.LateDropped++
			c.mu.Unlock()
			continue
		}
		c.complete(series, call(ctx, job.number))
	}
}

// Closed-loop maximum stress: at most capacity workers each hold one RPC.
// There is no scheduling queue, no catch-up backlog, and no fabricated target.
func (c *stressCollector) saturationWorker(ctx context.Context, series *stressSeries, call stressRPC) {
	for {
		c.mu.Lock()
		now := time.Now()
		if ctx.Err() != nil || !now.Before(c.deadline) {
			c.mu.Unlock()
			return
		}
		index := windowIndex(now.Sub(c.start))
		number := series.nextNumber
		series.nextNumber++
		series.stats.Scheduled++
		series.stats.Started++
		series.windows[index].Started++
		c.mu.Unlock()
		if ctx.Err() != nil || !time.Now().Before(c.deadline) {
			c.mu.Lock()
			series.stats.Scheduled--
			series.stats.Started--
			series.windows[index].Started--
			c.mu.Unlock()
			return
		}
		c.complete(series, call(ctx, number))
	}
}
func (c *stressCollector) complete(series *stressSeries, out stressOutcome) {
	elapsed := time.Since(c.start)
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := windowIndex(elapsed)
	w := &series.windows[idx]
	if out.cancelled {
		series.stats.Cancelled++
		w.Cancelled++
	} else if out.errorCode != "" {
		series.stats.Errors++
		w.Errors++
		if out.miss {
			series.stats.Misses++
		}
		if series.stats.ErrorCodes == nil {
			series.stats.ErrorCodes = map[string]int{}
		}
		series.stats.ErrorCodes[out.errorCode]++
	} else {
		series.stats.Success++
		w.Success++
		if series.saturated {
			series.histogram.add(out.latency)
			series.windowHistograms[idx].add(out.latency)
		} else {
			series.values = append(series.values, out.latency)
			series.windowValues[idx] = append(series.windowValues[idx], out.latency)
		}
	}
}
func (c *stressCollector) snapshot(base StressSummary, v StressSettings, elapsed, offered time.Duration, terminal bool) *StressSummary {
	c.mu.Lock()
	if c.offerClosed {
		offered = c.offerElapsed
	}
	if !terminal {
		// Live polling must account for completions recorded while acquiring the lock.
		elapsed = max(elapsed, time.Since(c.start))
	}
	r, w := c.read, c.write
	clone := func(x *stressSeries) {
		x.values = slices.Clone(x.values)
		for i := range x.windowValues {
			x.windowValues[i] = slices.Clone(x.windowValues[i])
		}
		if x.stats.ErrorCodes != nil {
			m := map[string]int{}
			for k, n := range x.stats.ErrorCodes {
				m[k] = n
			}
			x.stats.ErrorCodes = m
		}
	}
	clone(&r)
	clone(&w)
	c.mu.Unlock()
	stats := func(x *stressSeries, planned int) StressOpStats {
		a := x.stats
		if x.saturated {
			a.NotScheduled = 0
		} else {
			a.NotScheduled = planned - a.Scheduled
		}
		a.InFlight = a.Started - a.Success - a.Errors - a.Cancelled
		if elapsed > 0 {
			a.CompletedRPS = float64(a.Success+a.Errors+a.Cancelled) / elapsed.Seconds()
			a.SuccessRPS = float64(a.Success) / elapsed.Seconds()
		}
		if x.saturated {
			a.P50MS, a.P95MS, a.P99MS = x.histogram.quantiles()
		} else {
			a.P50MS, a.P95MS, a.P99MS = percentiles(x.values)
		}
		return a
	}
	base.ElapsedMS = milliseconds(elapsed)
	base.OfferedMS = milliseconds(offered)
	base.Read = stats(&r, v.ReadRPS*v.DurationSec)
	base.Write = stats(&w, v.WriteRPS*v.DurationSec)
	base.Windows = []StressWindow{}
	for i := 0; i <= windowIndex(elapsed); i++ {
		end := min(elapsed, time.Duration(i+1)*time.Second)
		start := time.Duration(i) * time.Second
		if end <= start {
			continue
		}
		rw, ww := r.windows[i], w.windows[i]
		if r.saturated {
			rw.P95MS = r.windowHistograms[i].percentile(95)
		} else {
			_, rw.P95MS, _ = percentiles(r.windowValues[i])
		}
		if w.saturated {
			ww.P95MS = w.windowHistograms[i].percentile(95)
		} else {
			_, ww.P95MS, _ = percentiles(w.windowValues[i])
		}
		base.Windows = append(base.Windows, StressWindow{milliseconds(start), milliseconds(end), rw, ww})
	}
	return &base
}
func runStress(ctx context.Context, v StressSettings, base StressSummary, read, write stressRPC, publish func(*StressSummary)) error {
	c := &stressCollector{read: stressSeries{stats: base.Read, saturated: v.SaturateRead, jobs: make(chan stressJob, v.ReadConcurrency), capacity: v.ReadConcurrency}, write: stressSeries{stats: base.Write, saturated: v.SaturateWrite, jobs: make(chan stressJob, v.WriteConcurrency), capacity: v.WriteConcurrency}}
	var wg sync.WaitGroup
	setupFixed := func(series *stressSeries, call stressRPC) {
		if series.saturated {
			return
		}
		if v.AutoConcurrency {
			series.spawn = func() { wg.Go(func() { c.worker(ctx, series, call) }) }
		} else {
			for range series.capacity {
				wg.Go(func() { c.worker(ctx, series, call) })
			}
		}
	}
	// Fixed workers are ready before the measured interval, as in v1/v2.
	setupFixed(&c.read, read)
	setupFixed(&c.write, write)
	c.start = time.Now()
	duration := time.Duration(v.DurationSec) * time.Second
	c.deadline = c.start.Add(duration)
	setupMaximum := func(series *stressSeries, call stressRPC) {
		if series.saturated {
			for range series.capacity {
				wg.Go(func() { c.saturationWorker(ctx, series, call) })
			}
		}
	}
	setupMaximum(&c.read, read)
	setupMaximum(&c.write, write)
	snapshotStop := make(chan struct{})
	var publisher sync.WaitGroup
	publisher.Go(func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-snapshotStop:
				return
			case <-tick.C:
				elapsed := time.Since(c.start)
				publish(c.snapshot(base, v, elapsed, min(elapsed, duration), false))
			}
		}
	})
	ticker := time.NewTicker(stressTick)
	defer ticker.Stop()
	var offered time.Duration
	schedule := func(elapsed time.Duration, final bool) {
		for _, entry := range []struct {
			series *stressSeries
			rate   int
		}{{&c.read, v.ReadRPS}, {&c.write, v.WriteRPS}} {
			due := scheduledThrough(elapsed, entry.rate, entry.rate*v.DurationSec)
			eligible := due - scheduledThrough(elapsed-stressSchedulingGrace, entry.rate, entry.rate*v.DurationSec)
			if final {
				eligible = 0
			}
			c.offer(entry.series, due, eligible, elapsed)
		}
	}
	// First offer is due at time zero; subsequent offers have no catch-up backlog.
	if ctx.Err() == nil {
		schedule(0, false)
	}
loop:
	for {
		select {
		case <-ctx.Done():
			offered = min(time.Since(c.start), duration)
			break loop
		case <-ticker.C:
			elapsed := time.Since(c.start)
			if elapsed >= duration {
				offered = duration
				schedule(duration, true)
				break loop
			}
			schedule(elapsed, false)

		}
	}
	c.mu.Lock()
	c.offerClosed, c.offerElapsed = true, offered
	c.mu.Unlock()
	close(c.read.jobs)
	close(c.write.jobs)
	wg.Wait()
	// Freeze elapsed at the last drained RPC; final snapshot/percentile sorting is
	// measurement post-processing, not Gateway latency or throughput time.
	elapsed := time.Since(c.start)
	close(snapshotStop)
	publisher.Wait()
	publish(c.snapshot(base, v, elapsed, offered, true))
	return ctx.Err()
}
func validateStressRecord(run Run) error {
	v := run.Settings.Stress
	s := run.Stress
	if v == nil || s == nil || (s.Protocol != stressProtocol && s.Protocol != stressProtocolV2 && s.Protocol != stressProtocolV1) || len(s.Windows) > stressMaxWindows {
		return errors.New("invalid stress record")
	}
	if _, err := normalizeStress(run.Settings); err != nil {
		return err
	}
	if s.Protocol != stressProtocol && (v.saturating() || v.WriteRPS > stressLegacyWriteMax || v.fixedPlanned() > stressLegacyMaxOffers) {
		return errors.New("legacy stress limits exceeded")
	}
	if s.Protocol == stressProtocol {
		if s.ProgressUnit != v.progressUnit() {
			return errors.New("invalid stress progress unit")
		}
		if s.OfferedMS < 0 || s.OfferedMS > float64(v.DurationSec*1000) || s.ElapsedMS < s.OfferedMS || math.IsNaN(s.ElapsedMS) || math.IsNaN(s.OfferedMS) || math.IsInf(s.ElapsedMS, 0) || math.IsInf(s.OfferedMS, 0) {
			return errors.New("invalid stress timing")
		}
	}
	for _, pair := range []struct {
		a          StressOpStats
		rate       int
		saturation bool
	}{{s.Read, v.ReadRPS, v.SaturateRead}, {s.Write, v.WriteRPS, v.SaturateWrite}} {
		a := pair.a
		for _, n := range []int{a.Scheduled, a.Started, a.Success, a.Errors, a.Cancelled, a.Dropped, a.NotScheduled, a.Misses} {
			if n < 0 {
				return errors.New("negative stress counters")
			}
		}
		if s.Protocol != stressProtocolV1 && (a.LateDropped < 0 || a.CapacityDropped < 0 || a.LateDropped+a.CapacityDropped != a.Dropped) {
			return errors.New("inconsistent stress drop breakdown")
		}
		if s.Protocol == stressProtocol && (a.Mode != stressOpMode(pair.rate, pair.saturation) || a.LatencyMethod != stressLatencyMethod(pair.saturation)) {
			return errors.New("invalid stress stream mode or latency method")
		}
		if a.TargetRPS != pair.rate || a.Scheduled != a.Started+a.Dropped || a.Started != a.Success+a.Errors+a.Cancelled || a.InFlight != 0 || a.Misses > a.Errors {
			return errors.New("inconsistent stress counters")
		}
		if pair.saturation {
			if a.Scheduled != a.Started || a.Dropped != 0 || a.NotScheduled != 0 {
				return errors.New("inconsistent saturation counters")
			}
		} else if a.Scheduled+a.NotScheduled != pair.rate*v.DurationSec {
			return errors.New("inconsistent fixed stress counters")
		}
		for _, n := range []float64{a.CompletedRPS, a.SuccessRPS, a.P50MS, a.P95MS, a.P99MS} {
			if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) {
				return errors.New("invalid stress measures")
			}
		}
	}
	if s.Protocol != stressProtocolV1 {
		var totals [2]StressWindowOp
		for _, window := range s.Windows {
			for i, op := range []StressWindowOp{window.Read, window.Write} {
				if op.LateDropped < 0 || op.CapacityDropped < 0 || op.LateDropped+op.CapacityDropped != op.Dropped {
					return errors.New("inconsistent stress window drop breakdown")
				}
				if s.Protocol == stressProtocol {
					if min(op.Started, op.Success, op.Errors, op.Cancelled, op.Dropped) < 0 {
						return errors.New("negative stress window counters")
					}
					x := &totals[i]
					x.Started += op.Started
					x.Success += op.Success
					x.Errors += op.Errors
					x.Cancelled += op.Cancelled
					x.Dropped += op.Dropped
					x.LateDropped += op.LateDropped
					x.CapacityDropped += op.CapacityDropped
				}
			}
		}
		if s.Protocol == stressProtocol {
			for i, a := range []StressOpStats{s.Read, s.Write} {
				x := totals[i]
				if x.Started != a.Started || x.Success != a.Success || x.Errors != a.Errors || x.Cancelled != a.Cancelled || x.Dropped != a.Dropped || x.LateDropped != a.LateDropped || x.CapacityDropped != a.CapacityDropped {
					return errors.New("stress window counters disagree with totals")
				}
			}
		}
	}
	return nil
}
