package loadbenchmark

import "testing"

func TestTimedManualConcurrencyBounds(t *testing.T) {
	for _, c := range []int{1, 32, 33, 256} {
		s, err := (Settings{RPS: 100, Concurrency: c, Pulse: &PulseSettings{DurationSec: 1}}).defaults()
		if err != nil || s.Concurrency != c {
			t.Fatalf("timed concurrency %d, %v", c, err)
		}
	}
	for _, settings := range []Settings{
		{RPS: 100, Concurrency: 257, Pulse: &PulseSettings{DurationSec: 1}},
		{RPS: 100, Concurrency: 33, Pulse: &PulseSettings{}},
		{RPS: 100, Concurrency: 33},
		{Concurrency: 1, Pulse: &PulseSettings{DurationSec: 1, SaturateRead: true, SaturateWrite: true}},
	} {
		if _, err := settings.defaults(); err == nil {
			t.Fatalf("accepted out-of-bounds settings %+v", settings)
		}
	}
}
