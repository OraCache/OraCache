package shardraft

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestSendLoopSnapshotTimeout(t *testing.T) {
	cases := []struct {
		name     string
		timeout  time.Duration
		snapshot bool
		want     error
	}{
		{name: "default bounds a slow snapshot", snapshot: true, want: context.DeadlineExceeded},
		{name: "explicit timeout allows a slow snapshot", timeout: 3 * time.Second, snapshot: true},
		{name: "ordinary message retains its shorter timeout", timeout: 3 * time.Second, want: context.DeadlineExceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := Config{
					RegionID: "test", GroupID: "test", PeerID: 1, Peers: []Peer{{ID: 1}},
					SendTimeout: time.Second, SnapshotSendTimeout: tc.timeout,
				}
				cfg, err := cfg.normalized()
				if err != nil {
					t.Fatal(err)
				}
				n := &Instance{cfg: cfg, transport: delayedTransport{delay: 2 * time.Second}, deliveries: make(chan delivery)}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				queue := make(chan outgoing)
				go n.sendLoop(ctx, 2, queue)

				queue <- outgoing{snapshot: tc.snapshot}
				result := <-n.deliveries

				if !errors.Is(result.err, tc.want) {
					t.Fatalf("slow send returned %v, want %v", result.err, tc.want)
				}
			})
		})
	}
}

func TestNegativeSnapshotSendTimeoutIsInvalid(t *testing.T) {
	cfg := Config{
		RegionID: "test", GroupID: "test", PeerID: 1, Peers: []Peer{{ID: 1}},
		SnapshotSendTimeout: -time.Second,
	}

	if _, err := cfg.normalized(); err == nil {
		t.Fatal("accepted a negative snapshot send timeout")
	}
}

type delayedTransport struct{ delay time.Duration }

func (d delayedTransport) Send(ctx context.Context, _ string, _ uint64, _ []byte) error {
	timer := time.NewTimer(d.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
