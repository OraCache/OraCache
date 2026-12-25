package store

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"

	"github.com/google/btree"
)

// Image is an immutable point-in-time copy of a Store, either captured from a
// live Store (writable) or read from a stream (installable). Encoding, little
// endian (version 1 without deadlines, version 2 with them):
//
//	header 64 bytes: "ORACARN1" through "ORACARN4", MaxVersions u32, MaxValueBytes u32,
//	  MaxBytes u64, seq u64, keys u64, records u64, recordBytes u64, orderBytes u64
//	v4 adds one policy byte after the header, and before each key a u32 metadata
//	length followed by zero bytes or [max i64][rev u64, timestamp i64]...
//	order table, orderBytes: keys from LRU front to back, each [len u32][deadline i64 since v2][latest revision u64 since v3][key]
//	records, recordBytes: the arena records of live versions, copied verbatim in
//	  physical order with adjacent ranges coalesced
//
// Stale and deleted bytes are never written and values are not re-encoded.
//
// A captured image holds two copy-on-write clones: the recency tree, which
// gives the order table, and the location tree of live records, which gives
// the records. Both clones and their items are immutable, so the live Store
// keeps mutating its own trees (path copying) while the image is written.
type Image struct {
	cfg                     Config
	seq                     uint64
	order                   *btree.BTreeG[recency]
	locs                    *btree.BTreeG[loc]
	keys, records           int64
	recordBytes, orderBytes int64
	size                    int64
	versioned               bool
	writable                bool
	detached                atomic.Pointer[detachedState]
}

type detachedState struct {
	cfg Config
	seq uint64
	state
}

const (
	imageMagic        = "ORACARN1"
	imageMagicTTL     = "ORACARN2"
	imageMagicCAS     = "ORACARN3"
	imageMagicVersion = "ORACARN4"
	imageHeader       = 64
)

// Size is the exact encoded length.
func (img *Image) Size() int64 { return img.size }

// CapturePages indexes only matching keys, oldest first, sharing immutable arena
// records. Each page is an independent Store image, never splitting a key.
func (s *Store) CapturePages(keep func(string) bool, target, limit int64) ([]*Image, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	versioned := s.metadataBytes > 0 || s.cfg.StaleVersionPolicy != RejectStale
	header := int64(imageHeader)
	if versioned {
		header++
	}
	newPage := func() *Image {
		return &Image{
			cfg: s.cfg, seq: s.seq, size: header, versioned: versioned, writable: true,
			order: btree.NewG(treeDegree, lessRecency), locs: btree.NewG(treeDegree, lessLoc),
		}
	}
	page := newPage()
	var pages []*Image
	var err error
	s.order.Ascend(func(it recency) bool {
		if !keep(it.key) {
			return true
		}
		versions := s.entries[it.key].versions
		order := int64(20 + len(it.key))
		if versioned {
			order += 4 + int64(len(it.metadata))
		}
		size := order
		for _, v := range versions {
			size += int64(v.ref.n)
		}
		if size+header > limit {
			err = ErrNoSpace
			return false
		}
		if page.keys != 0 && page.size+size > target {
			pages = append(pages, page)
			page = newPage()
		}
		page.order.ReplaceOrInsert(it)
		for _, v := range versions {
			page.locs.ReplaceOrInsert(loc(v.ref))
		}
		page.keys++
		page.records += int64(len(versions))
		page.orderBytes += order
		page.recordBytes += size - order
		page.size += size
		return true
	})
	if err != nil {
		return nil, err
	}
	return append(pages, page), nil
}

// AppendPage is for a detached staging Store only. Reject the entire page
// before inserting anything if it overlaps, misroutes or exceeds capacity.
// The caller transfers ownership of immutable page bytes, which may also
// be referenced by the retained Raft entry.
func (s *Store) AppendPage(page []byte, keep func(string) bool) error {
	img, err := s.readImage(bytes.NewReader(page), int64(len(page)), page)
	if err != nil {
		return err
	}
	d := img.detached.Swap(nil)
	if len(s.entries) > 0 && d.seq != s.seq {
		return errors.New("store: incompatible page")
	}
	if d.used > s.cfg.MaxBytes-s.used {
		return ErrNoSpace
	}
	for key := range d.entries {
		if !keep(key) || s.entries[key] != nil {
			return errors.New("store: invalid page key")
		}
	}
	if len(s.entries) == 0 {
		s.state, s.seq = d.state, d.seq
		return nil
	}
	s.ActivateImport(&Store{cfg: d.cfg, state: d.state, seq: d.seq})
	return nil
}

// CaptureImage freezes the Store in O(1) under the mutex: two tree clones and
// the incrementally kept counts. It does not depend on the number of keys or
// versions. Later writes, deletes, eviction and reclamation never change the
// bytes the image refers to: records are immutable, the segments they live in
// are held by the cloned location tree through ordinary Go pointers, and the
// live trees copy a shared node before changing it.
func (s *Store) CaptureImage() *Image {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := &s.arena
	img := &Image{
		cfg:         s.cfg,
		seq:         s.seq,
		order:       s.order.Clone(),
		locs:        a.locs.Clone(),
		keys:        int64(len(s.entries)),
		records:     int64(a.locs.Len()),
		recordBytes: a.liveBytes,
		orderBytes:  s.orderBytes,
		writable:    true,
	}
	img.orderBytes += 16 * img.keys
	img.versioned = s.metadataBytes > 0 || s.cfg.StaleVersionPolicy != RejectStale
	if img.versioned {
		img.orderBytes += 4*img.keys + s.metadataBytes
		img.size++ // policy byte
	}
	img.size += imageHeader + img.orderBytes + img.recordBytes
	return img
}

// WriteImage streams the image. It can be called repeatedly, also concurrently.
func (img *Image) WriteImage(ctx context.Context, w io.Writer) error {
	if !img.writable {
		return errors.New("store: image is not writable")
	}
	bw := bufio.NewWriterSize(w, 64<<10)
	var h [imageHeader]byte
	copy(h[:], imageMagicCAS)
	if img.versioned {
		copy(h[:], imageMagicVersion)
	}
	binary.LittleEndian.PutUint32(h[8:], uint32(img.cfg.MaxVersions))
	binary.LittleEndian.PutUint32(h[12:], uint32(img.cfg.MaxValueBytes))
	binary.LittleEndian.PutUint64(h[16:], uint64(img.cfg.MaxBytes))
	binary.LittleEndian.PutUint64(h[24:], img.seq)
	binary.LittleEndian.PutUint64(h[32:], uint64(img.keys))
	binary.LittleEndian.PutUint64(h[40:], uint64(img.records))
	binary.LittleEndian.PutUint64(h[48:], uint64(img.recordBytes))
	binary.LittleEndian.PutUint64(h[56:], uint64(img.orderBytes))
	bw.Write(h[:])
	if img.versioned {
		bw.WriteByte(policyID(img.cfg.StaleVersionPolicy))
	}

	// Order table: keys from the most to the least recent.
	var err error
	var keys, orderBytes int64
	img.order.Descend(func(it recency) bool {
		if keys&1023 == 0 {
			if err = ctx.Err(); err != nil {
				return false
			}
		}
		keys++
		orderBytes += 4 + int64(len(it.key))
		binary.LittleEndian.PutUint32(h[:4], uint32(len(it.key)))
		binary.LittleEndian.PutUint64(h[4:12], uint64(it.expiresAt))
		binary.LittleEndian.PutUint64(h[12:20], it.latestRev)
		orderBytes += 16
		if img.versioned {
			binary.LittleEndian.PutUint32(h[20:], uint32(len(it.metadata)))
			bw.Write(h[:24])
			bw.Write(it.metadata)
			orderBytes += 4 + int64(len(it.metadata))
		} else {
			bw.Write(h[:20])
		}
		_, err = bw.WriteString(it.key)
		return err == nil
	})
	if err != nil {
		return err
	}

	// Records: live ranges only, straight from the location tree in physical
	// order. Adjacent records of one segment are written as one range.
	var written, count int64
	var run loc
	flush := func() {
		if run.seg != nil {
			_, err = bw.Write(run.seg.buf[run.off : run.off+run.n])
			written += int64(run.n)
		}
	}
	img.locs.Ascend(func(l loc) bool {
		if count&1023 == 0 {
			if err = ctx.Err(); err != nil {
				return false
			}
		}
		count++
		if run.seg == l.seg && run.off+run.n == l.off {
			run.n += l.n
			return true
		}
		flush()
		run = l
		return err == nil
	})
	if err != nil {
		return err
	}
	flush()
	if err != nil {
		return err
	}
	if keys != img.keys || orderBytes != img.orderBytes || count != img.records || written != img.recordBytes {
		return fmt.Errorf("store: image wrote %d keys, %d order bytes, %d records, %d record bytes; want %d, %d, %d, %d",
			keys, orderBytes, count, written, img.keys, img.orderBytes, img.records, img.recordBytes)
	}
	return bw.Flush()
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// ReadImage reads exactly size bytes and validates everything into a detached
// image. The live Store is not touched; RestoreImage installs the result. The
// allocation follows the bytes that actually arrive, not the header's claims.
func (s *Store) ReadImage(ctx context.Context, r io.Reader, size int64) (*Image, error) {
	img, err := s.readImage(bufio.NewReaderSize(ctxReader{ctx, io.LimitReader(r, size)}, 64<<10), size, nil)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("store: read image: %w", err)
	}
	return img, nil
}

// ReleaseForRestore drops live arenas without invalidating borrowed values or captures.
func (s *Store) ReleaseForRestore() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = newState(s.cfg)
}

type imageLayout struct{ prefix, seq, keys, records, recordBytes, orderBytes uint64 }

func (s *Store) readHeader(r io.Reader, size int64) (imageLayout, error) {
	cfg := s.cfg
	var h [imageHeader]byte
	if size < imageHeader {
		return imageLayout{}, errors.New("image shorter than its header")
	}
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return imageLayout{}, err
	}
	u32, u64 := binary.LittleEndian.Uint32, binary.LittleEndian.Uint64
	prefix := uint64(4)
	if string(h[:8]) == imageMagicVersion {
		if size <= imageHeader {
			return imageLayout{}, errors.New("missing version policy")
		}
		var policy [1]byte
		if _, err := io.ReadFull(r, policy[:]); err != nil {
			return imageLayout{}, err
		}
		if policy[0] != policyID(cfg.StaleVersionPolicy) {
			return imageLayout{}, errors.New("image version policy mismatch")
		}
		prefix = 24
		size--
	} else if string(h[:8]) == imageMagicCAS {
		prefix = 20
	} else if string(h[:8]) == imageMagicTTL {
		prefix += 8
	} else if string(h[:8]) != imageMagic {
		return imageLayout{}, errors.New("bad image magic")
	}
	if u32(h[8:]) != uint32(cfg.MaxVersions) || u32(h[12:]) != uint32(cfg.MaxValueBytes) || u64(h[16:]) != uint64(cfg.MaxBytes) {
		return imageLayout{}, errors.New("image config differs from store config")
	}
	seq, keys, records, recordBytes, orderBytes := u64(h[24:]), u64(h[32:]), u64(h[40:]), u64(h[48:]), u64(h[56:])
	total := uint64(size - imageHeader)
	if orderBytes > total || recordBytes != total-orderBytes || keys > orderBytes/(prefix+1) ||
		(prefix < 20 && records < keys) || records > keys*uint64(cfg.MaxVersions) || records > recordBytes/recordHeader {
		return imageLayout{}, errors.New("inconsistent image section lengths")
	}

	return imageLayout{prefix, seq, keys, records, recordBytes, orderBytes}, nil
}

func (s *Store) readImage(r io.Reader, size int64, page []byte) (*Image, error) {
	h, err := s.readHeader(r, size)
	if err != nil {
		return nil, err
	}
	cfg := s.cfg
	u32, u64 := binary.LittleEndian.Uint32, binary.LittleEndian.Uint64
	prefix, seq, keys, records, recordBytes, orderBytes := h.prefix, h.seq, h.keys, h.records, h.recordBytes, h.orderBytes
	st := newState(cfg)
	front := make([]*entry, 0, min(keys, 1<<16)) // grows with the keys that arrive
	var maxKey uint64
	for left, i := orderBytes, uint64(0); i < keys; i++ {
		var l [24]byte
		if left <= prefix {
			return nil, errors.New("truncated order table")
		}
		if _, err := io.ReadFull(r, l[:prefix]); err != nil {
			return nil, err
		}
		metadata := uint64(u32(l[20:]))
		if metadata > left-prefix || (metadata != 0 && (metadata%16 != 8 || metadata/16 > uint64(cfg.MaxVersions) || metadata > uint64(cfg.MaxBytes))) {
			return nil, errors.New("invalid version metadata length")
		}
		left -= metadata
		var meta []byte
		if metadata != 0 {
			meta = make([]byte, metadata)
			if _, err := io.ReadFull(r, meta); err != nil {
				return nil, err
			}
		}
		n := uint64(u32(l[:]))
		if n == 0 || n > left-prefix || n > uint64(cfg.MaxBytes) {
			return nil, errors.New("invalid key length")
		}
		deadline := int64(u64(l[4:]))
		if deadline < 0 {
			return nil, errors.New("invalid expiration deadline")
		}
		key := make([]byte, n)
		if _, err := io.ReadFull(r, key); err != nil {
			return nil, err
		}
		if st.entries[string(key)] != nil {
			return nil, errors.New("duplicate key")
		}
		e := &entry{key: string(key), expiresAt: deadline, latestRev: u64(l[12:])}
		if meta != nil {
			maximum := int64(u64(meta))
			e.maxVersion = &maximum
			for meta = meta[8:]; len(meta) > 0; meta = meta[16:] {
				rev, ts := u64(meta), int64(u64(meta[8:]))
				if rev == 0 || rev > e.latestRev || ts > maximum {
					return nil, errors.New("invalid version metadata")
				}
				e.versions = append(e.versions, stored{Rev: rev, Timestamp: &ts})
			}
		}
		front = append(front, e)
		st.entries[e.key] = e
		left -= prefix + n
		maxKey = max(maxKey, n)
		if i == keys-1 && left != 0 {
			return nil, errors.New("order table has trailing bytes")
		}
	}
	if keys == 0 && orderBytes != 0 {
		return nil, errors.New("order table without keys")
	}

	// A complete page already contains a packed, immutable segment. Only the
	// stream reader needs to allocate writable storage for incoming records.
	var packed *segment
	if page != nil && recordBytes != 0 {
		buf := page[uint64(len(page))-recordBytes:]
		packed = &segment{id: 1, buf: buf, used: len(buf), live: len(buf)}
		st.arena.sealed[packed] = struct{}{}
		st.arena.nextID = 1
		st.arena.resident = int64(len(buf))
	}
	var count uint64
	for left := recordBytes; left > 0; count++ {
		var rh [recordHeader]byte
		if left < recordHeader {
			return nil, errors.New("truncated record header")
		}
		seg, off := packed, int(recordBytes-left)
		if seg != nil {
			copy(rh[:], seg.buf[off:])
		} else if _, err := io.ReadFull(r, rh[:]); err != nil {
			return nil, err
		}
		rev, klen, dlen := u64(rh[:]), uint64(u32(rh[8:])), uint64(u32(rh[12:]))
		n := recordHeader + klen + dlen
		if klen == 0 || klen > maxKey || dlen > uint64(cfg.MaxValueBytes) || n > left || n > maxRecord || rev == 0 || rev > seq {
			return nil, errors.New("invalid record")
		}
		if seg == nil {
			seg, off = st.arena.reserve(int(n))
			copy(seg.buf[off:], rh[:])
			if _, err := io.ReadFull(r, seg.buf[off+recordHeader:off+int(n)]); err != nil {
				return nil, err
			}
		}
		e := st.entries[string(seg.buf[off+recordHeader:off+recordHeader+int(klen)])]
		if e == nil {
			return nil, errors.New("record for a key outside the order table")
		}
		r := ref{seg, uint32(off), uint32(n)}
		st.arena.track(r)
		idx := slices.IndexFunc(e.versions, func(v stored) bool { return v.Rev == rev })
		if idx >= 0 {
			if e.versions[idx].ref.seg != nil {
				return nil, errors.New("duplicate record")
			}
			e.versions[idx].ref = r
		} else {
			e.versions = append(e.versions, stored{Rev: rev, ref: r})
		}
		if len(e.versions) > cfg.MaxVersions {
			return nil, errors.New("too many versions")
		}
		left -= n
	}
	if count != records {
		return nil, errors.New("record count mismatch")
	}
	for _, e := range front {
		slices.SortFunc(e.versions, func(a, b stored) int { return cmp.Compare(a.Rev, b.Rev) })
		var newest uint64
		if n := len(e.versions); n > 0 {
			newest = e.versions[n-1].Rev
		}
		if prefix < 20 {
			e.latestRev = newest
		}
		if e.latestRev == 0 && (e.maxVersion == nil || e.expiresAt != 0) || e.latestRev < newest || e.latestRev > seq {
			return nil, fmt.Errorf("invalid latest revision for %q", e.key)
		}
		if e.maxVersion != nil {
			if !sortHistory(e.versions) {
				return nil, errors.New("invalid version history")
			}
			for _, v := range e.versions {
				if v.ref.seg == nil {
					return nil, errors.New("version metadata without record")
				}
			}
		}
		e.size = e.computeSize()
		if e.latestRev != 0 {
			st.used += e.size
		}
	}
	st.setOrder(front)
	if st.used+st.tombstoneBytes > cfg.MaxBytes {
		return nil, fmt.Errorf("image uses %d bytes, over the %d limit", st.used+st.tombstoneBytes, cfg.MaxBytes)
	}
	img := &Image{size: size}
	img.detached.Store(&detachedState{cfg: cfg, seq: seq, state: st})
	return img, nil
}

// RestoreImage atomically replaces the whole state with a detached image. An
// image installs once. On error the Store is unchanged.
func (s *Store) RestoreImage(img *Image) error {
	return s.RestoreImageWithImport(img, nil, false)
}

// RestoreImageWithImport validates the staged reservation before replacing live state.
func (s *Store) RestoreImageWithImport(img *Image, staged *Store, allowEviction bool) error {
	d := img.detached.Swap(nil)
	if d == nil {
		return errors.New("store: image is not installable")
	}
	if d.cfg != s.cfg {
		return errors.New("store: image config differs from store config")
	}
	return s.install(d.seq, d.state, staged, allowEviction)
}
func policyID(p StaleVersionPolicy) byte {
	switch p {
	case KeepHistory:
		return 2
	case IgnoreStale:
		return 1
	}
	return 0
}

// Freeze only scalar metadata in the order tree, never references to old segments.
func (st *state) indexOrder(e *entry) {
	it := recency{rec: e.rec, key: e.key, expiresAt: e.expiresAt, latestRev: e.latestRev}
	if e.maxVersion != nil {
		meta := make([]byte, 0, 8+16*len(e.versions))
		meta = binary.LittleEndian.AppendUint64(meta, uint64(*e.maxVersion))
		for _, v := range e.versions {
			if v.Timestamp != nil {
				meta = binary.LittleEndian.AppendUint64(meta, v.Rev)
				meta = binary.LittleEndian.AppendUint64(meta, uint64(*v.Timestamp))
			}
		}
		it.metadata = meta
	}
	old, _ := st.order.ReplaceOrInsert(it)
	st.metadataBytes += int64(len(it.metadata) - len(old.metadata))
	if e.latestRev == 0 {
		st.tombstones.ReplaceOrInsert(it)
		st.tombstoneBytes += e.size
	}
}
