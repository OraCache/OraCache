package cpconfig

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// Holder хранит последний успешный неизменяемый snapshot конфигурации. Apply —
// единственный mutator: он валидирует перед заменой, отклоняет устаревшие revision
// и сохраняет число фиксированных партиций. Читатели используют Current без блокировки.
//
// Holder нельзя копировать после первого использования.
type Holder struct {
	mu  sync.Mutex
	cur atomic.Pointer[Config]
}

// NewHolder возвращает пустой holder. Current возвращает nil, пока не применён
// валидный snapshot.
func NewHolder() *Holder { return &Holder{} }

// Apply применяет новую ревизию статической конфигурации.
func (h *Holder) Apply(next *Config) error {
	return h.apply(next, false)
}

// ApplyView обновляет динамические данные, в том числе при прежней ревизии.
func (h *Holder) ApplyView(next *Config) error {
	return h.apply(next, true)
}

func (h *Holder) apply(next *Config, allowSameRevision bool) error {
	if err := next.Validate(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	old := h.cur.Load()
	if old != nil {
		if next.Revision < old.Revision ||
			(next.Revision == old.Revision && !allowSameRevision) {
			return fmt.Errorf("%w: have %d, got %d", ErrStaleRevision, old.Revision, next.Revision)
		}
		if next.PartitionCount != old.PartitionCount && !(allowSameRevision && old.BucketCount != 0 &&
			next.BucketCount == old.BucketCount && next.PartitionCount > old.PartitionCount && next.Revision > old.Revision) {
			return fmt.Errorf("%w: have %d, got %d", ErrPartitionCountChanged, old.PartitionCount, next.PartitionCount)
		}
	}
	h.cur.Store(next.Clone())
	return nil
}

// Current возвращает текущий неизменяемый snapshot или nil, если он не применён.
func (h *Holder) Current() *Config { return h.cur.Load() }

// Revision возвращает текущую revision конфигурации или 0, если snapshot не применён.
func (h *Holder) Revision() uint64 {
	if cur := h.cur.Load(); cur != nil {
		return cur.Revision
	}
	return 0
}
