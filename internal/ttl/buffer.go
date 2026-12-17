package ttl

import (
	"container/list"
	"sync"
)

const DefaultBufferCapacity = 4096

type ReadEvent struct {
	Key         string
	ObservedRev uint64
}

// Buffer contains local, uncommitted observations.
// It is not part of replicated state or checkpoints.
type Buffer struct {
	mu       sync.Mutex
	capacity int
	byKey    map[string]*list.Element
	order    *list.List // first pending observation first
}

func NewBuffer(capacity int) *Buffer {
	return &Buffer{
		capacity: capacity,
		byKey:    make(map[string]*list.Element),
		order:    list.New(),
	}
}

func (b *Buffer) Record(key string, observedRev uint64) bool {
	if b == nil || b.capacity <= 0 || key == "" || observedRev == 0 {
		return false
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	event := ReadEvent{Key: key, ObservedRev: observedRev}

	if el := b.byKey[key]; el != nil {
		if observedRev > el.Value.(ReadEvent).ObservedRev {
			el.Value = event
		}
		return true
	}

	if b.order.Len() >= b.capacity {
		return false
	}

	b.byKey[key] = b.order.PushBack(event)
	return true
}

func (b *Buffer) Drain(limit int) []ReadEvent {
	if b == nil || limit <= 0 {
		return nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	var batch []ReadEvent
	for len(batch) < limit {
		el := b.order.Front()
		if el == nil {
			break
		}

		event := el.Value.(ReadEvent)
		batch = append(batch, event)
		delete(b.byKey, event.Key)
		b.order.Remove(el)
	}
	return batch
}

func (b *Buffer) RecordBatch(events []ReadEvent) bool {
	if b == nil || b.capacity <= 0 || len(events) == 0 {
		return false
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	newKeys := make(map[string]struct{})
	for _, event := range events {
		if event.Key == "" || event.ObservedRev == 0 {
			return false
		}
		if b.byKey[event.Key] == nil {
			newKeys[event.Key] = struct{}{}
		}
	}

	if len(newKeys) > b.capacity-b.order.Len() {
		return false
	}

	for _, event := range events {
		if el := b.byKey[event.Key]; el != nil {
			if event.ObservedRev > el.Value.(ReadEvent).ObservedRev {
				el.Value = event
			}
		} else {
			b.byKey[event.Key] = b.order.PushBack(event)
		}
	}
	return true
}
