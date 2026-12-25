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
	mu               sync.Mutex
	capacity         int
	dropped, refused uint64
	byKey            map[string]*list.Element
	order            *list.List        // first pending observation first
	canDrain         func(string) bool // eligibility at the last drain, nil if unrestricted
}

// ObservationStats returns pending distinct keys, dropped observations and refused batches.
func (b *Buffer) ObservationStats() (keys int, dropped, refused uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.order.Len(), b.dropped, b.refused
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
		// If the head can drain, the next batch will free space. Otherwise
		// let a ready owner displace it without scanning the queue on Get.
		b.dropped++
		head := b.order.Front()
		oldest := head.Value.(ReadEvent)
		if b.canDrain == nil || !b.canDrain(key) || b.canDrain(oldest.Key) {
			return false
		}
		delete(b.byKey, oldest.Key)
		b.order.Remove(head)
	}

	b.byKey[key] = b.order.PushBack(event)
	return true
}

func (b *Buffer) Drain(limit int) []ReadEvent {
	return b.drain(limit, nil)
}

// Keep observations for busy owners in the bounded buffer, where later
// reads can still update their revision without changing their order.
func (b *Buffer) drain(limit int, eligible func(string) bool) []ReadEvent {
	if b == nil || limit <= 0 {
		return nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	b.canDrain = eligible
	var batch []ReadEvent
	for el := b.order.Front(); el != nil && len(batch) < limit; {
		next := el.Next()
		event := el.Value.(ReadEvent)
		if eligible == nil || eligible(event.Key) {
			batch = append(batch, event)
			delete(b.byKey, event.Key)
			b.order.Remove(el)
		}
		el = next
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
		b.refused++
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
