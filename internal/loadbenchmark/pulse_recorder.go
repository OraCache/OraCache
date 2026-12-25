package loadbenchmark

import (
	"math"
	"slices"
	"sort"
	"sync"
	"time"
)

// A transient event updates its one-second bucket; events are never retained.
type pulseEvent struct {
	when     time.Duration
	kind     byte
	write    bool
	latency  float64
	source   string
	ops      PulseCounts
	observed bool
}

// Once a later bucket exists, an earlier bucket is immutable except for the
// one-time sorting/cache initialized by concurrent status readers. The live
// bucket is copied under Service.mu; no sorting happens in the request lock.
type pulseBucket struct {
	counts                                PulseWindow
	reads, writes                         []float64
	readHist, writeHist                   pulseHistogram
	approximate                           bool
	hits, misses                          int
	once                                  sync.Once
	combinedP50, combinedP95, combinedP99 *float64
}

func (b *pulseBucket) clone() *pulseBucket {
	return &pulseBucket{counts: b.counts, reads: slices.Clone(b.reads), writes: slices.Clone(b.writes), readHist: b.readHist.clone(), writeHist: b.writeHist.clone(), approximate: b.approximate, hits: b.hits, misses: b.misses}
}

func (b *pulseBucket) sorted() {
	b.once.Do(func() {
		if b.approximate {
			b.readHist.quant(&b.counts.Read)
			b.writeHist.quant(&b.counts.Write)
			if b.readHist.n+b.writeHist.n > 0 {
				var all pulseHistogram
				all.merge(b.readHist)
				all.merge(b.writeHist)
				p50, p95, p99 := all.quantiles()
				b.combinedP50, b.combinedP95, b.combinedP99 = &p50, &p95, &p99
			}
			return
		}
		sort.Float64s(b.reads)
		sort.Float64s(b.writes)
		sortedQuant(&b.counts.Read, [][]float64{b.reads})
		sortedQuant(&b.counts.Write, [][]float64{b.writes})
		all := [][]float64{b.reads, b.writes}
		if len(b.reads)+len(b.writes) > 0 {
			p50, p95, p99 := acrossQuantiles(all)
			b.combinedP50, b.combinedP95, b.combinedP99 = &p50, &p95, &p99
		}
	})
}

type pulseRecorder struct {
	mode                      string
	start, end                time.Time
	buckets                   []*pulseBucket
	peak, limit               int
	plannedRead, plannedWrite int
	duration                  time.Duration
	readRPS, writeRPS         int
	approximate               bool
	adaptive                  *PulseAdaptiveResult
}

// record is called with Service.mu held and timestamps assigned under the lock.
func (p *pulseRecorder) record(e pulseEvent) {
	i := min(maxTimelineWindows-1, max(0, int(e.when/time.Second)))
	for len(p.buckets) <= i {
		p.buckets = append(p.buckets, &pulseBucket{approximate: p.approximate})
	}
	b := p.buckets[i]
	if p.approximate {
		accumulate(&b.counts, e, nil, nil)
		if e.kind == 'c' {
			if e.write {
				b.writeHist.add(e.latency)
			} else {
				b.readHist.add(e.latency)
			}
		}
	} else {
		accumulate(&b.counts, e, &b.reads, &b.writes)
	}
	if e.kind == 'c' {
		if e.source == "hit" {
			b.hits++
		} else if e.source == "miss" {
			b.misses++
		}
	}
}

// capture must be called with the owning service lock held. Immutable bucket
// references are cheap to share. Copy only the newest, still writable bucket.
func (p *pulseRecorder) capture() *pulseRecorder {
	c := *p
	c.buckets = slices.Clone(p.buckets)
	if p.adaptive != nil {
		a := *p.adaptive
		a.Read = slices.Clone(a.Read)
		a.Write = slices.Clone(a.Write)
		c.adaptive = &a
	}
	if len(c.buckets) > 0 {
		i := len(c.buckets) - 1
		c.buckets[i] = p.buckets[i].clone()
	}
	if c.end.IsZero() {
		c.end = time.Now()
	}
	return &c
}

func accumulate(w *PulseWindow, e pulseEvent, rv, wv *[]float64) {
	a, v := &w.Read, rv
	if e.write {
		a, v = &w.Write, wv
	}
	switch e.kind {
	case 's':
		a.Sent++
	case 'b':
		a.Capacity++
	case 'l':
		a.Late++
	case 'c', 'e':
		if e.kind == 'c' {
			a.Success++
			if v != nil {
				*v = append(*v, e.latency)
			}
		} else {
			a.Errors++
		}
		if e.observed {
			w.Ops.add(e.ops)
		} else {
			w.Missing++
		}
	}
}

func addPulseOp(a *PulseOp, b PulseOp) {
	a.Sent += b.Sent
	a.Success += b.Success
	a.Errors += b.Errors
	a.Late += b.Late
	a.Capacity += b.Capacity
}
func addPulseWindow(a *PulseWindow, b PulseWindow) {
	addPulseOp(&a.Read, b.Read)
	addPulseOp(&a.Write, b.Write)
	a.Ops.add(b.Ops)
	a.Missing += b.Missing
}

func measuredCounts(op *PulseOp, planned *int) {
	scheduled, completed := op.Sent+op.Late+op.Capacity, op.Success+op.Errors
	op.Planned, op.Scheduled, op.Completed = planned, &scheduled, &completed
}

// plannedBefore gives exact scheduled count for [0, end), with the original
// integer-nanosecond floor schedule. End is clamped to the offered interval.
func plannedBefore(end, duration time.Duration, rate int) int {
	end = max(0, min(end, duration))
	return int((int64(end)*int64(rate) + int64(time.Second) - 1) / int64(time.Second))
}

// Nearest-rank percentiles across immutable sorted chunks. Nonnegative finite
// milliseconds have monotonic IEEE-754 bit patterns, so binary selection over
// the representable range finds an actual observed sample. Each probe costs
// logarithmic searches in at most one chunk per time bucket, not O(N log N)
// re-sorting the accumulated phase on every status poll.
func acrossRank(chunks [][]float64, n, rank int) float64 {
	if n == 0 {
		return 0
	}
	var lo, hi uint64
	initialized := false
	for _, xs := range chunks {
		if len(xs) == 0 {
			continue
		}
		a, b := math.Float64bits(xs[0]), math.Float64bits(xs[len(xs)-1])
		if !initialized || a < lo {
			lo = a
		}
		if !initialized || b > hi {
			hi = b
		}
		initialized = true
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		v := math.Float64frombits(mid)
		count := 0
		for _, xs := range chunks {
			count += sort.Search(len(xs), func(i int) bool { return xs[i] > v })
		}
		if count >= rank {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return math.Float64frombits(lo)
}
func acrossQuantiles(chunks [][]float64) (float64, float64, float64) {
	n := 0
	for _, xs := range chunks {
		n += len(xs)
	}
	return acrossRank(chunks, n, (n*50+99)/100), acrossRank(chunks, n, (n*95+99)/100), acrossRank(chunks, n, (n*99+99)/100)
}
func sortedQuant(op *PulseOp, chunks [][]float64) {
	if op.Success == 0 {
		return
	}
	p50, p95, p99 := acrossQuantiles(chunks)
	op.P50, op.P95, op.P99 = &p50, &p95, &p99
}

type pulseLatencySummary struct {
	p50, p99     float64
	distribution *LatencyDistribution
}

func (p *pulseRecorder) snapshot(final bool) (Live, PhaseSeries, PulseResult, pulseLatencySummary) {
	end := p.end
	if end.IsZero() {
		end = time.Now()
	}
	elapsed := max(time.Duration(0), end.Sub(p.start))
	ms := milliseconds(elapsed)
	n := max(1, min(maxTimelineWindows, int((elapsed-1)/time.Second)+1), len(p.buckets))
	ser := PhaseSeries{Mode: p.mode, IntervalMS: 1000, Partial: !final, Windows: make([]PhaseWindow, n)}
	readChunks, writeChunks := make([][]float64, 0, n), make([][]float64, 0, n)
	var readHist, writeHist pulseHistogram
	res := PulseResult{Peak: p.peak, Limit: p.limit, Adaptive: p.adaptive}
	if p.approximate {
		res.LatencyMethod = "histogram-upper-bound-v1"
	}
	l := Live{Mode: p.mode, ElapsedMS: ms}
	for i := range ser.Windows {
		w := &ser.Windows[i]
		w.StartMS = float64(i) * 1000
		w.EndMS = min(ms, w.StartMS+1000)
		counts := PulseWindow{}
		if i < len(p.buckets) {
			b := p.buckets[i]
			b.sorted()
			counts = b.counts
			w.Hits, w.Misses = b.hits, b.misses
			w.P50MS, w.P95MS, w.P99MS = b.combinedP50, b.combinedP95, b.combinedP99
			if p.approximate {
				readHist.merge(b.readHist)
				writeHist.merge(b.writeHist)
			} else {
				readChunks = append(readChunks, b.reads)
				writeChunks = append(writeChunks, b.writes)
			}
			addPulseWindow(&res.PulseWindow, counts)
			l.Hits += b.hits
			l.Misses += b.misses
		}
		var plannedR, plannedW *int
		if p.duration > 0 && !p.approximate {
			start, finish := time.Duration(i)*time.Second, min(elapsed, time.Duration(i+1)*time.Second)
			r := plannedBefore(finish, p.duration, p.readRPS) - plannedBefore(start, p.duration, p.readRPS)
			q := plannedBefore(finish, p.duration, p.writeRPS) - plannedBefore(start, p.duration, p.writeRPS)
			plannedR, plannedW = &r, &q
		}
		measuredCounts(&counts.Read, plannedR)
		measuredCounts(&counts.Write, plannedW)
		w.Pulse = &counts
		w.Success = counts.Read.Success + counts.Write.Success
		w.Errors = counts.Read.Errors + counts.Write.Errors
		w.Completed = w.Success + w.Errors
		w.ResponseSelects = int64(counts.Ops.Select)
		if w.EndMS > w.StartMS {
			w.RPS = float64(w.Completed) * 1000 / (w.EndMS - w.StartMS)
		}
	}
	if p.approximate {
		measuredCounts(&res.Read, nil)
		measuredCounts(&res.Write, nil)
	} else {
		measuredCounts(&res.Read, &p.plannedRead)
		measuredCounts(&res.Write, &p.plannedWrite)
	}
	if p.duration > 0 {
		offered := milliseconds(min(elapsed, p.duration))
		res.OfferedMS = &offered
	}
	if p.approximate {
		readHist.quant(&res.Read)
		writeHist.quant(&res.Write)
	} else {
		sortedQuant(&res.Read, readChunks)
		sortedQuant(&res.Write, writeChunks)
	}
	l.Success = res.Read.Success + res.Write.Success
	l.Errors = res.Read.Errors + res.Write.Errors
	l.Completed = l.Success + l.Errors
	l.DBSelects = int64(res.Ops.Select)
	if ms > 0 {
		l.RPS = 1000 * float64(l.Completed) / ms
	}
	var summary pulseLatencySummary
	if p.approximate {
		var all pulseHistogram
		all.merge(readHist)
		all.merge(writeHist)
		summary.p50, l.P95MS, summary.p99 = all.quantiles()
		if final {
			summary.distribution = all.distribution()
		}
	} else {
		chunks := append(readChunks, writeChunks...)
		if final {
			both := make([]float64, 0, l.Success)
			for _, xs := range chunks {
				both = append(both, xs...)
			}
			sort.Float64s(both)
			summary.p50, l.P95MS, summary.p99 = percentile(both, 50), percentile(both, 95), percentile(both, 99)
			summary.distribution = summarizeLatency(both)
		} else {
			l.P95MS = acrossRank(chunks, l.Success, (l.Success*95+99)/100)
		}
	}
	l.Pulse = &res
	return l, ser, res, summary

}

func (p *pulseRecorder) live(previous []PhaseSeries) (*Live, []PhaseSeries) {
	l, series, _, _ := p.capture().snapshot(false)
	return &l, append(previous, series)
}
