package shardraft

import (
	"testing"
	"time"
)

func TestClockChangeBeyondSkewStopsExpiry(t *testing.T) {
	elapsed := 12 * time.Second
	for _, test := range []struct {
		name   string
		offset time.Duration
		stable bool
	}{
		{"exact forward boundary", MaxClockSkew, true},
		{"exact backward boundary", -MaxClockSkew, true},
		{"forward jump", MaxClockSkew + time.Nanosecond, false},
		{"backward jump", -MaxClockSkew - time.Nanosecond, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if stable := clockOffsetWithinSkew(elapsed+test.offset, elapsed); stable != test.stable {
				t.Fatalf("offset %v: stable=%t", test.offset, stable)
			}
		})
	}
}

func TestSkewAcrossLeadersRequiresFreshClockAgreement(t *testing.T) {
	oldLeader := time.Unix(1_000, 0)
	probeTime := 10 * time.Millisecond
	for _, direction := range []time.Duration{-1, 1} {
		within := oldLeader.Add(direction * time.Second)
		if !clocksAgree(within, within.Add(probeTime), oldLeader) {
			t.Fatalf("offset %v must allow a new interval", within.Sub(oldLeader))
		}
		beyond := oldLeader.Add(direction * (MaxClockSkew + probeTime))
		if clocksAgree(beyond, beyond.Add(probeTime), oldLeader) {
			t.Fatalf("offset %v incorrectly confirms new leader's wall clock", beyond.Sub(oldLeader))
		}
	}
}
