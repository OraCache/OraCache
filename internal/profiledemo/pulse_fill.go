package profiledemo

import (
	"context"
	"sync"
)

// pulseFills coalesces cache misses by exact cache key, only while requests
// are in flight. It never retains results or starts background goroutines.
// A cancelled owner releases the slot; a waiter rechecks cache and can retry.
type pulseFills struct {
	mu     sync.Mutex
	active map[string]*pulseFill
}

type pulseFill struct {
	ready chan struct{}
	refs  int
}

func (f *pulseFills) acquire(ctx context.Context, key string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	if f.active == nil {
		f.active = make(map[string]*pulseFill)
	}
	entry, waiting := f.active[key]
	if !waiting {
		entry = &pulseFill{ready: make(chan struct{}, 1)}
		f.active[key] = entry
	}
	entry.refs++
	f.mu.Unlock()
	drop := func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		entry.refs--
		if entry.refs == 0 {
			delete(f.active, key)
		}
	}
	release := func() {
		entry.ready <- struct{}{}
		drop()
	}
	if waiting {
		select {
		case <-ctx.Done():
			drop()
			return nil, ctx.Err()
		case <-entry.ready:
		}
	}
	// Cancellation and an available slot can win the select together.
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}
