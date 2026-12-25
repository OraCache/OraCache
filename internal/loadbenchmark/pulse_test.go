package loadbenchmark

import (
	"crypto/sha256"
	"reflect"
	"testing"
	"time"
)

func TestPulsePlanDeterministicIndependentRates(t *testing.T) {
	ids := []int{2, 9, 2, 4, 12, 3, 5, 6, 8, 6, 10, 4}
	cfg := Settings{RPS: 4, Pulse: &PulseSettings{WriteRPS: 2, Auto: true}}
	plan := pulsePlan(cfg, ids)
	if !reflect.DeepEqual(plan, pulsePlan(cfg, ids)) {
		t.Fatal("the same input must produce exactly the same offer trace")
	}
	if len(plan) != len(ids) {
		t.Fatalf("planned %d of %d offers", len(plan), len(ids))
	}
	var rs, ws int
	var previous time.Duration
	for i, o := range plan {
		if o.id != ids[i] || o.due < previous {
			t.Fatalf("offer %d changed trace order: %+v", i, o)
		}
		previous = o.due
		if o.write {
			if want := time.Duration(ws) * 500 * time.Millisecond; o.due != want {
				t.Fatalf("write %d due %s, want %s", ws, o.due, want)
			}
			ws++
		} else {
			if want := time.Duration(rs) * 250 * time.Millisecond; o.due != want {
				t.Fatalf("read %d due %s, want %s", rs, o.due, want)
			}
			rs++
		}
	}
	if rs != 8 || ws != 4 {
		t.Fatalf("read/write count = %d/%d, want 8/4", rs, ws)
	}
	for _, tc := range []struct {
		name        string
		read, write int
		expectWrite bool
	}{
		{name: "read only", read: 8},
		{name: "write only", write: 8, expectWrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pulsePlan(Settings{RPS: tc.read, Pulse: &PulseSettings{WriteRPS: tc.write}}, ids)
			for i, o := range p {
				if o.write != tc.expectWrite || o.due != time.Duration(i)*125*time.Millisecond {
					t.Fatalf("unexpected offer %d: %+v", i, o)
				}
			}
		})
	}
}

func TestPulseRecorderSeparatesOfferAndCompletionWindows(t *testing.T) {
	start := time.Unix(100, 0)
	p := pulseRecorder{
		mode: "cold", start: start, end: start.Add(2500 * time.Millisecond), peak: 2, limit: 32,
	}
	for _, event := range []pulseEvent{
		{when: 500 * time.Millisecond, kind: 's'},
		{when: 600 * time.Millisecond, kind: 's', write: true},
		{when: 700 * time.Millisecond, kind: 'l', write: true},
		{when: 800 * time.Millisecond, kind: 'b'},
		{when: 1100 * time.Millisecond, kind: 'c', latency: 600, source: "miss", observed: true, ops: PulseCounts{Select: 1, Get: 1, Fill: 1}},
		{when: 1500 * time.Millisecond, kind: 'c', write: true, latency: 900, observed: true, ops: PulseCounts{Update: 1, Invalidate: 1}},
		{when: 1600 * time.Millisecond, kind: 's'},
		{when: 2000 * time.Millisecond, kind: 'e'},
		{when: 2200 * time.Millisecond, kind: 's', write: true},
		{when: 2400 * time.Millisecond, kind: 'e', write: true, observed: true, ops: PulseCounts{Invalidate: 1}},
	} {
		p.record(event)
	}
	live, series, got, _ := p.capture().snapshot(true)
	if series.Partial || len(series.Windows) != 3 || got.Peak != 2 || got.Limit != 32 {
		t.Fatalf("bad timeline or limits: %+v %+v", series, got)
	}
	a, b, c := series.Windows[0], series.Windows[1], series.Windows[2]
	if a.Completed != 0 || a.Pulse.Read.Sent != 1 || a.Pulse.Write.Sent != 1 || a.Pulse.Read.Capacity != 1 || a.Pulse.Write.Late != 1 || a.Pulse.Ops != (PulseCounts{}) {
		t.Fatalf("offers/skip incorrectly counted as completions: %+v", a.Pulse)
	}
	if b.Completed != 2 || b.Hits != 0 || b.Misses != 1 || b.Pulse.Read.Sent != 1 || b.Pulse.Write.Sent != 0 || b.Pulse.Ops != (PulseCounts{Select: 1, Update: 1, Get: 1, Fill: 1, Invalidate: 1}) || b.RPS != 2 {
		t.Fatalf("unexpected completion window: %+v", b)
	}
	if b.Pulse.Read.P95 == nil || *b.Pulse.Read.P95 != 600 || b.Pulse.Write.P95 == nil || *b.Pulse.Write.P95 != 900 {
		t.Fatalf("read/write latency aggregated together: %+v", b.Pulse)
	}
	if c.Completed != 2 || c.Pulse.Missing != 1 || c.Pulse.Read.Errors != 1 || c.Pulse.Write.Errors != 1 || c.Pulse.Ops.Invalidate != 1 || c.Pulse.Read.P95 != nil || c.Pulse.Write.P95 != nil || c.RPS != 4 {
		t.Fatalf("errors or missing/partial interval handled incorrectly: %+v", c)
	}
	if got.Read.Sent != 2 || got.Read.Success != 1 || got.Read.Capacity != 1 || got.Read.Errors != 1 || got.Write.Sent != 2 || got.Write.Success != 1 || got.Write.Late != 1 || got.Write.Errors != 1 || live.Completed != 4 || live.Success != 2 || live.Errors != 2 || live.DBSelects != 1 || got.Missing != 1 {
		t.Fatalf("phase totals do not reconcile: %+v %+v", got, live)
	}
}

func TestPulseReferenceVerifiesExactSeedAndUpdatedProfile(t *testing.T) {
	original := []byte(`{"id":7,"city":"Paris","connections":[1,2],"activity":[]}`)
	updated := []byte(`{"id":7,"city":"Pulse 7","connections":[1,2],"activity":[]}`)
	got, err := referenceFor(original, 7)
	if err != nil {
		t.Fatal(err)
	}
	if got.baseline != sha256.Sum256(original) || got.updated != sha256.Sum256(updated) {
		t.Fatal("reference must preserve every immutable profile field")
	}
	inconsistent := []byte(`{"id":7,"city":"Pulse 7","connections":[],"activity":[]}`)
	if got.updated == sha256.Sum256(inconsistent) {
		t.Fatal("changed non-city data accepted")
	}
	if _, err := referenceFor(original, 8); err == nil {
		t.Fatal("wrong ID accepted")
	}
	if _, err := referenceFor([]byte(`{"id":7}`), 7); err == nil {
		t.Fatal("missing city accepted")
	}
}
