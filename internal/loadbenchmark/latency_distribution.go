package loadbenchmark

// Fixed inclusive boundaries preserve exact cumulative counts without retaining
// every request's timing. The version defines units and boundary semantics.
const latencyDistributionVersion = "http-latency-v1"

var latencyBoundsMS = [...]float64{0.125, 0.25, 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192}

type LatencyBucket struct {
	LEMS       float64 `json:"le_ms"`
	Cumulative int     `json:"cumulative"`
}

// LatencyDistribution describes successful, complete, validated HTTP responses
// only. Overflow is the count above the last finite boundary, not a bucket
// assigned a fabricated latency. Min/Max are absent if no sample succeeded.
type LatencyDistribution struct {
	Version     string          `json:"version"`
	SampleCount int             `json:"sample_count"`
	Buckets     []LatencyBucket `json:"buckets"`
	Overflow    int             `json:"overflow"`
	MinMS       *float64        `json:"min_ms,omitempty"`
	MaxMS       *float64        `json:"max_ms,omitempty"`
}

// summarizeLatency runs after the phase, on the same sorted values used by
// nearest-rank percentiles. It adds no work to individual request timings.
func summarizeLatency(sorted []float64) *LatencyDistribution {
	out := &LatencyDistribution{
		Version: latencyDistributionVersion, SampleCount: len(sorted),
		Buckets: make([]LatencyBucket, len(latencyBoundsMS)),
	}
	i := 0
	for b, upper := range latencyBoundsMS {
		for i < len(sorted) && sorted[i] <= upper {
			i++
		}
		out.Buckets[b] = LatencyBucket{LEMS: upper, Cumulative: i}
	}
	out.Overflow = len(sorted) - i
	if len(sorted) > 0 {
		lo, hi := sorted[0], sorted[len(sorted)-1]
		out.MinMS, out.MaxMS = &lo, &hi
	}
	return out
}
