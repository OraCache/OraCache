package node

import (
	"container/list"
	"sync"
)

const defaultReadBufferCapacity = 4096

type readEvent struct {
	Key         string
	ObservedRev uint64
}

// readBuffer contains local, uncommitted observations.
// It is not part of replicated state or checkpoints.
type readBuffer struct {
	mu       sync.Mutex
	capacity int
	byKey    map[string]*list.Element
	order    *list.List // oldest observation first
}

func newReadBuffer(capacity int) *readBuffer {
	return &readBuffer{
		capacity: capacity,
		byKey:    make(map[string]*list.Element),
		order:    list.New(),
	}
}

func (b *readBuffer) record(key string, observedRev uint64) bool {
	if b == nil || b.capacity <= 0 || key == "" || observedRev == 0 {
		return false
	}
	if !b.mu.TryLock() {
		return false
	}
	defer b.mu.Unlock()

	event := readEvent{Key: key, ObservedRev: observedRev}

	if el := b.byKey[key]; el != nil {
		el.Value = event
		b.order.MoveToBack(el)
		return true
	}

	if b.order.Len() >= b.capacity {
		oldest := b.order.Front()
		delete(b.byKey, oldest.Value.(readEvent).Key)
		b.order.Remove(oldest)
	}

	b.byKey[key] = b.order.PushBack(event)
	return true
}

func (b *readBuffer) drain(limit int) []readEvent {
	if b == nil || limit <= 0 {
		return nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	var batch []readEvent
	for len(batch) < limit {
		el := b.order.Front()
		if el == nil {
			break
		}

		event := el.Value.(readEvent)
		batch = append(batch, event)
		delete(b.byKey, event.Key)
		b.order.Remove(el)
	}
	return batch
}
