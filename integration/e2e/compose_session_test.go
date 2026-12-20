//go:build e2e

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

// Testcontainers Compose v0.33 closes its Ryuk connections when Up returns.
// Keep one session lease until Down completes: otherwise Ryuk can delete
// a healthy service in the middle of a long fault or even a slow startup.
// Register this before registering the stack's cleanup (LIFO).
func holdComposeSession(t *testing.T, ctx context.Context) {
	t.Helper()
	provider, err := testcontainers.NewDockerProvider()
	if err != nil {
		t.Fatalf("create compose reaper provider: %v", err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	if provider.Config().Config.RyukDisabled {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	reaper, err := testcontainers.NewReaper(ctx, testcontainers.SessionID(), provider, "")
	if err != nil {
		t.Fatalf("reuse compose reaper: %v", err)
	}
	done, err := reaper.Connect()
	if err != nil {
		t.Fatalf("hold compose reaper session: %v", err)
	}
	t.Cleanup(func() { close(done) })
}
