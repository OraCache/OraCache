package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
)

const checkpointFormat = 1

type checkpoint struct {
	Format int    `json:"format"`
	Config Config `json:"config"`
	// Seq is the global revision counter; it also covers deleted revisions.
	Seq uint64 `json:"seq"`
	// Keys are ordered from most to least recently written (LRU front to back).
	Keys []checkpointKey `json:"keys"`
}

type checkpointKey struct {
	Key      string              `json:"key"`
	Versions []checkpointVersion `json:"versions"`
}

type checkpointVersion struct {
	Rev  uint64 `json:"rev"`
	Data []byte `json:"data"`
}

type frozenKey struct {
	key      string
	versions []stored
}

type frozen struct {
	cfg  Config
	seq  uint64
	used int64
	keys []frozenKey
}

// freeze records LRU order and the retained version lists for the legacy JSON
// checkpoint, in O(keys). Records are immutable, arena segments are kept alive
// by the refs and version lists are replaced, never edited, so the view stays
// valid. The image path does not use it.
func (s *Store) freeze() frozen {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := frozen{cfg: s.cfg, seq: s.seq, used: s.used, keys: make([]frozenKey, 0, len(s.entries))}
	s.order.Descend(func(it recency) bool {
		e := s.entries[it.key]
		f.keys = append(f.keys, frozenKey{e.key, e.versions})
		return true
	})
	return f
}

// CaptureCheckpoint is the JSON (format 1) encoder over a frozen view.
func (s *Store) CaptureCheckpoint() func(context.Context, io.Writer) error {
	f := s.freeze()
	cfg, seq, used, keys := f.cfg, f.seq, f.used, f.keys
	return func(ctx context.Context, w io.Writer) error {
		// Reserve from the live accounted size, including base64 expansion.
		// Escaped keys and revision metadata can make the exact size differ.
		if grower, ok := w.(interface{ Grow(int) }); ok && used <= math.MaxInt/2 {
			grower.Grow(int(used + used/3))
		}
		// Use encoding/json for keys and values, retaining the format-1
		// escaping, base64, and null/empty semantics. Bound scratch to one key.
		header, err := json.Marshal(checkpoint{Format: checkpointFormat, Config: cfg, Seq: seq, Keys: []checkpointKey{}})
		if err != nil {
			return err
		}
		// Leave the empty keys array open and emit its closing ]} after the loop.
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
				versions = append(versions, checkpointVersion{Rev: v.Rev, Data: v.ref.data()})
			}
			data, err := json.Marshal(checkpointKey{Key: k.key, Versions: versions})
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
	if c.Format != checkpointFormat {
		return fmt.Errorf("store: unsupported checkpoint format %d", c.Format)
	}
	if c.Config != s.cfg {
		return fmt.Errorf("store: checkpoint config %+v differs from store config %+v", c.Config, s.cfg)
	}
	st := newState(s.cfg)
	front := make([]*entry, 0, len(c.Keys))
	for _, k := range c.Keys {
		if k.Key == "" || st.entries[k.Key] != nil {
			return fmt.Errorf("store: checkpoint has an empty or duplicate key")
		}
		if n := len(k.Versions); n == 0 || n > s.cfg.MaxVersions {
			return fmt.Errorf("store: checkpoint key %q has %d versions", k.Key, n)
		}
		e := &entry{key: k.Key}
		var prev uint64
		for _, v := range k.Versions {
			if v.Rev <= prev || v.Rev > c.Seq || len(v.Data) > s.cfg.MaxValueBytes || int64(len(k.Key))+int64(len(v.Data))+recordHeader > maxRecord {
				return fmt.Errorf("store: checkpoint key %q has an invalid version", k.Key)
			}
			prev = v.Rev
			e.versions = append(e.versions, stored{Rev: v.Rev, ref: st.arena.add(k.Key, v.Rev, v.Data)})
		}
		e.size = e.computeSize()
		st.used += e.size
		front = append(front, e)
		st.entries[k.Key] = e
	}
	st.setOrder(front)
	if st.used > s.cfg.MaxBytes && !(len(st.entries) == 1 && len(c.Keys[0].Versions) == 1) {
		return fmt.Errorf("store: checkpoint uses %d bytes, over the %d limit", st.used, s.cfg.MaxBytes)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq, s.state = c.Seq, st
	return nil
}
