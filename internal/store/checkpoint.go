package store

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
)

const checkpointFormat = 2

type checkpoint struct {
	Format int    `json:"format"`
	Config Config `json:"config"`
	// Seq is the global revision counter; it also covers deleted revisions.
	Seq uint64 `json:"seq"`
	// Keys are ordered from most to least recently written (LRU front to back).
	Keys       []checkpointKey `json:"keys"`
	Tombstones []tombstone     `json:"tombstones,omitempty"`
}

type checkpointKey struct {
	Key        string              `json:"key"`
	Versions   []checkpointVersion `json:"versions"`
	MaxVersion *int64              `json:"max_version,omitempty"`
}

type checkpointVersion struct {
	Rev       uint64 `json:"rev"`
	Data      []byte `json:"data"`
	Timestamp *int64 `json:"version,omitempty"`
}

// CaptureCheckpoint freezes LRU order and the retained version lists. Store
// owns each payload and never mutates its bytes. Sealing slice capacity forces
// the next Put to allocate; Delete and eviction already detach truncated lists.
func (s *Store) CaptureCheckpoint() func(context.Context, io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	type frozenKey struct {
		key        string
		versions   []Version
		maxVersion *int64
	}
	keys := make([]frozenKey, 0, len(s.entries))
	tombstones := make([]tombstone, 0, len(s.tombstones))
	cfg, seq, used := s.cfg, s.seq, s.used+s.tombstoneBytes
	for el := s.lru.Front(); el != nil; el = el.Next() {
		e := el.Value.(*entry)
		e.versions = e.versions[:len(e.versions):len(e.versions)]
		keys = append(keys, frozenKey{key: e.key, versions: e.versions, maxVersion: e.maxVersion})
	}
	for el := s.tombstoneOrder.Front(); el != nil; el = el.Next() {
		tombstones = append(tombstones, el.Value.(tombstone))
	}
	return func(ctx context.Context, w io.Writer) error {
		// Reserve from the live accounted size, including base64 expansion.
		// Escaped keys and revision metadata can make the exact size differ.
		if grower, ok := w.(interface{ Grow(int) }); ok && used <= math.MaxInt/2 {
			grower.Grow(int(used + used/3))
		}
		// Use encoding/json for keys and values, retaining the original
		// escaping, base64, and null/empty semantics. Bound scratch to one key.
		header, err := json.Marshal(checkpoint{Format: checkpointFormat, Config: cfg, Seq: seq, Keys: []checkpointKey{}})
		if err != nil {
			return err
		}
		// Leave the empty keys array open to stream its entries.
		if _, err = w.Write(header[:len(header)-2]); err != nil {
			return err
		}
		var versions []checkpointVersion
		for i, k := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			versions = versions[:0]
			for _, v := range k.versions {
				versions = append(versions, checkpointVersion{Rev: v.Rev, Data: v.Data, Timestamp: v.Timestamp})
			}
			data, err := json.Marshal(checkpointKey{Key: k.key, Versions: versions, MaxVersion: k.maxVersion})
			if err != nil {
				return err
			}
			if i > 0 {
				if _, err := io.WriteString(w, ","); err != nil {
					return err
				}
			}
			if _, err = w.Write(data); err != nil {
				return err
			}
		}
		if len(tombstones) > 0 {
			if _, err := io.WriteString(w, `],"tombstones":[`); err != nil {
				return err
			}
			for index, record := range tombstones {
				if err := ctx.Err(); err != nil {
					return err
				}
				data, err := json.Marshal(record)
				if err != nil {
					return err
				}
				if index > 0 {
					if _, err := io.WriteString(w, ","); err != nil {
						return err
					}
				}
				if _, err := w.Write(data); err != nil {
					return err
				}
			}
		}
		_, err = io.WriteString(w, "]}")
		return err
	}
}

func (s *Store) Checkpoint() ([]byte, error) {
	var buf bytes.Buffer
	err := s.CaptureCheckpoint()(context.Background(), &buf)
	return buf.Bytes(), err
}

// Restore validates data completely and then replaces the whole state. On any
// error the current state is untouched. The checkpoint must have been taken
// with the same Config, otherwise eviction would no longer be deterministic.
func (s *Store) Restore(data []byte) error {
	var c checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return fmt.Errorf("store: decode checkpoint: %w", err)
	}
	if c.Format != checkpointFormat && c.Format != 1 {
		return fmt.Errorf("store: unsupported checkpoint format %d", c.Format)
	}
	if c.Format == 1 {
		c.Config.StaleVersionPolicy = s.cfg.StaleVersionPolicy
	}
	if c.Config != s.cfg {
		return fmt.Errorf("store: checkpoint config %+v differs from store config %+v", c.Config, s.cfg)
	}
	entries := make(map[string]*entry, len(c.Keys))
	lru := list.New()
	var used int64
	for _, k := range c.Keys {
		if k.Key == "" || entries[k.Key] != nil {
			return fmt.Errorf("store: checkpoint has an empty or duplicate key")
		}
		if n := len(k.Versions); n == 0 || n > s.cfg.MaxVersions {
			return fmt.Errorf("store: checkpoint key %q has %d versions", k.Key, n)
		}
		e := &entry{key: k.Key, maxVersion: k.MaxVersion}
		revisions := make(map[uint64]bool, len(k.Versions))
		for _, v := range k.Versions {
			if v.Rev == 0 || revisions[v.Rev] || v.Rev > c.Seq || len(v.Data) > s.cfg.MaxValueBytes {
				return fmt.Errorf("store: checkpoint key %q has an invalid version", k.Key)
			}
			revisions[v.Rev] = true
			if v.Timestamp != nil && (e.maxVersion == nil || *v.Timestamp > *e.maxVersion) {
				return fmt.Errorf("store: checkpoint key %q has an invalid timestamp", k.Key)
			}
			version := Version{Rev: v.Rev, Data: v.Data, Timestamp: v.Timestamp}
			if count := len(e.versions); count > 0 && !newer(version, e.versions[count-1]) {
				return fmt.Errorf("store: checkpoint key %q has unordered versions", k.Key)
			}
			e.versions = append(e.versions, version)
		}
		e.size = e.computeSize()
		used += e.size
		e.elem = lru.PushBack(e)
		entries[k.Key] = e
	}
	if used > s.cfg.MaxBytes && !(len(entries) == 1 && len(c.Keys[0].Versions) == 1 && c.Keys[0].MaxVersion == nil) {
		return fmt.Errorf("store: checkpoint uses %d bytes, over the %d limit", used, s.cfg.MaxBytes)
	}
	deleted := &Store{tombstones: make(map[string]*list.Element, len(c.Tombstones)), tombstoneOrder: list.New()}
	for _, record := range c.Tombstones {
		if record.Key == "" || entries[record.Key] != nil || deleted.tombstones[record.Key] != nil {
			return fmt.Errorf("store: checkpoint has an invalid tombstone")
		}
		deleted.remember(record.Key, &record.MaxVersion)
	}
	if deleted.tombstoneBytes > 0 && used+deleted.tombstoneBytes > s.cfg.MaxBytes {
		return fmt.Errorf("store: checkpoint tombstones exceed memory budget")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq, s.entries, s.lru, s.used = c.Seq, entries, lru, used
	s.tombstones, s.tombstoneOrder, s.tombstoneBytes = deleted.tombstones, deleted.tombstoneOrder, deleted.tombstoneBytes
	return nil
}
