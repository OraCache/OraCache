package loadbenchmark

import (
	"slices"
	"testing"
)

func TestLatencyDistributionInclusiveAndExact(t *testing.T) {
	values := []float64{0, 0.125, 0.125, 0.126, 0.25, 1, 16, 16.0001, 8192, 8193}
	d := summarizeLatency(values)
	want := []int{3, 5, 5, 6, 6, 6, 6, 7, 8, 8, 8, 8, 8, 8, 8, 8, 9}
	got := make([]int, len(d.Buckets))
	for i, b := range d.Buckets {
		got[i] = b.Cumulative
		if b.LEMS != latencyBoundsMS[i] {
			t.Fatalf("unexpected boundary: %+v", b)
		}
	}
	if !slices.Equal(want, got) || d.SampleCount != len(values) || d.Overflow != 1 || *d.MinMS != 0 || *d.MaxMS != 8193 {
		t.Fatalf("unexpected distribution: %+v counts %v", d, got)
	}
	for i, b := range d.Buckets {
		if b.Cumulative < 0 || b.Cumulative > len(values) || (i > 0 && b.Cumulative < d.Buckets[i-1].Cumulative) {
			t.Fatalf("non-monotonic counts: %+v", d)
		}
	}
}

func TestLatencyDistributionZeroAndOverflow(t *testing.T) {
	for _, values := range [][]float64{nil, {8193, 10000}} {
		d := summarizeLatency(values)
		if d.SampleCount != len(values) || d.Overflow != len(values) || d.Buckets[0].Cumulative != 0 || d.Buckets[len(d.Buckets)-1].Cumulative != 0 {
			t.Fatalf("unexpected distribution: %+v", d)
		}
		if len(values) == 0 && (d.MinMS != nil || d.MaxMS != nil) {
			t.Fatal("empty distribution must not have a minimum or maximum")
		}
	}
}
