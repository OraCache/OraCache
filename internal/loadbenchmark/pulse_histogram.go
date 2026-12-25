package loadbenchmark

import (
	"slices"
	"sort"
)

// A closed-loop phase has no RPS cap. Bounded histograms retain counts of
// ALL successful observations, never a sampled subset. The upper-bin edge
// estimates p50/p95/p99 with bounded error; the public CDF boundaries are
// included verbatim so cumulative counts at them remain exact.
func pulseHistogramEdges() []float64 {
	edges := []float64{0}
	for i := 1; i <= 1000; i++ {
		edges = append(edges, float64(i)/100)
	}
	for i := 101; i <= 1000; i++ {
		edges = append(edges, float64(i)/10)
	}
	for i := 101; i <= 1000; i++ {
		edges = append(edges, float64(i))
	}
	for i := 101; i <= 1000; i++ {
		edges = append(edges, float64(i)*10)
	}
	edges = append(edges, latencyBoundsMS[:]...)
	sort.Float64s(edges)
	return slices.Compact(edges)
}

var pulseHistogramBounds = pulseHistogramEdges()

type pulseHistogram struct {
	bins   []uint64
	n      uint64
	lo, hi float64
}

func (h *pulseHistogram) add(v float64) {
	if h.bins == nil {
		h.bins = make([]uint64, len(pulseHistogramBounds)+1)
	}
	i := sort.SearchFloat64s(pulseHistogramBounds, v)
	h.bins[i]++
	if h.n == 0 || v < h.lo {
		h.lo = v
	}
	if h.n == 0 || v > h.hi {
		h.hi = v
	}
	h.n++
}
func (h *pulseHistogram) merge(other pulseHistogram) {
	if other.n == 0 {
		return
	}
	if h.bins == nil {
		h.bins = make([]uint64, len(pulseHistogramBounds)+1)
	}
	for i, v := range other.bins {
		h.bins[i] += v
	}
	if h.n == 0 || other.lo < h.lo {
		h.lo = other.lo
	}
	if h.n == 0 || other.hi > h.hi {
		h.hi = other.hi
	}
	h.n += other.n
}
func (h pulseHistogram) clone() pulseHistogram { h.bins = slices.Clone(h.bins); return h }
func (h pulseHistogram) percentile(percent int) float64 {
	if h.n == 0 {
		return 0
	}
	rank := (h.n*uint64(percent) + 99) / 100
	var total uint64
	for i, n := range h.bins {
		total += n
		if total >= rank {
			if i >= len(pulseHistogramBounds) {
				return h.hi
			}
			return min(h.hi, pulseHistogramBounds[i])
		}
	}
	return h.hi
}
func (h pulseHistogram) quantiles() (float64, float64, float64) {
	return h.percentile(50), h.percentile(95), h.percentile(99)
}
func (h pulseHistogram) quant(op *PulseOp) {
	if h.n == 0 {
		return
	}
	p50, p95, p99 := h.quantiles()
	op.P50, op.P95, op.P99 = &p50, &p95, &p99
}
func (h pulseHistogram) distribution() *LatencyDistribution {
	d := &LatencyDistribution{Version: latencyDistributionVersion, SampleCount: int(h.n), Buckets: make([]LatencyBucket, len(latencyBoundsMS))}
	for i, b := range latencyBoundsMS {
		d.Buckets[i].LEMS = b
		if h.n == 0 {
			continue
		}
		end := sort.Search(len(pulseHistogramBounds), func(i int) bool { return pulseHistogramBounds[i] > b })
		var total uint64
		for _, n := range h.bins[:end] {
			total += n
		}
		d.Buckets[i].Cumulative = int(total)
	}
	d.Overflow = int(h.n) - d.Buckets[len(d.Buckets)-1].Cumulative
	if h.n > 0 {
		lo, hi := h.lo, h.hi
		d.MinMS, d.MaxMS = &lo, &hi
	}
	return d
}
