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
//	header 64 bytes: "ORACARN1", "ORACARN2", "ORACARN3" or "ORACARN5" (source versions), MaxVersions u32, MaxValueBytes u32,
//	  MaxBytes u64, seq u64, keys u64, records u64, recordBytes u64, orderBytes u64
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
	writable                bool
	versioned               bool
	detached                atomic.Pointer[detachedState]
}

type detachedState struct {
	cfg Config
	seq uint64
	state
}

const (
	imageMagic       = "ORACARN1"
	imageMagicTTL    = "ORACARN2"
	imageMagicCAS    = "ORACARN3"
	imageMagicSource = "ORACARN5"
	imageHeader      = 64
)

// Size is the exact encoded length.
func (img *Image) Size() int64 { return img.size }

// CapturePages indexes only matching keys, oldest first, sharing immutable arena
// records. Each page is an independent Store image, never splitting a key.
func (s *Store) CapturePages(keep func(string) bool, target, limit int64) ([]*Image, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	newPage := func() *Image {
		return &Image{
			cfg: s.cfg, seq: s.seq, size: imageHeader, writable: true,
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
		size := order
		for _, v := range versions {
			size += int64(v.ref.n)
		}
		if size+imageHeader > limit {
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
			page.versioned = page.versioned || trailerSize(v.ref.record()) != 0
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
		versioned:   a.versioned != 0,
		orderBytes:  s.orderBytes,
		writable:    true,
	}
	img.orderBytes += 16 * img.keys
	img.size = imageHeader + img.orderBytes + img.recordBytes
	return img
}

// WriteImage streams the image. It can be called repeatedly, also concurrently.
func (img *Image) WriteImage(ctx context.Context, w io.Writer) error {
	if !img.writable {
		return errors.New("store: image is not writable")
	}
	bw := bufio.NewWriterSize(w, 64<<10)
	var h [imageHeader]byte
	if img.versioned {
		copy(h[:], imageMagicSource)
	} else {
		copy(h[:], imageMagicCAS)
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
		bw.Write(h[:20])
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

type imageLayout struct {
	prefix, seq, keys, records, recordBytes, orderBytes uint64
	versioned                                           bool
}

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
	versioned := string(h[:8]) == imageMagicSource
	if versioned || string(h[:8]) == imageMagicCAS {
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

	return imageLayout{prefix, seq, keys, records, recordBytes, orderBytes, versioned}, nil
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
		var l [20]byte
		if left <= prefix {
			return nil, errors.New("truncated order table")
		}
		if _, err := io.ReadFull(r, l[:prefix]); err != nil {
			return nil, err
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
		klen, dlen := uint64(u32(rh[8:])), uint64(u32(rh[12:]))
		trailer := trailerSize(rh[:])
		if trailer != 0 && !h.versioned {
			return nil, errors.New("zero revision in legacy record")
		}
		n := recordHeader + klen + dlen + uint64(trailer)
		if klen == 0 || klen > maxKey || dlen > uint64(cfg.MaxValueBytes) || n > left || n > maxRecord {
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
		rev := recordRevision(r.record())
		if rev == 0 || rev > seq {
			return nil, errors.New("invalid record revision")
		}
		st.arena.track(r)
		e.versions = append(e.versions, stored{Rev: rev, ref: r})
		left -= n
	}
	if count != records {
		return nil, errors.New("record count mismatch")
	}
	for _, e := range front {
		slices.SortFunc(e.versions, func(a, b stored) int { return cmp.Compare(a.Rev, b.Rev) })
		for i := 1; i < len(e.versions); i++ {
			if e.versions[i-1].Rev == e.versions[i].Rev {
				return nil, fmt.Errorf("key %q repeats a revision", e.key)
			}
		}
		var newest uint64
		if n := len(e.versions); n > 0 {
			newest = e.versions[n-1].Rev
		}
		if prefix < 20 {
			e.latestRev = newest
		}
		if e.latestRev == 0 || e.latestRev < newest || e.latestRev > seq {
			return nil, fmt.Errorf("invalid latest revision for %q", e.key)
		}
		if len(e.versions) > cfg.MaxVersions {
			return nil, fmt.Errorf("key %q has %d versions", e.key, len(e.versions))
		}
		e.size = e.computeSize()
		st.used += e.size
	}
	st.setOrder(front)
	if st.used > cfg.MaxBytes {
		return nil, fmt.Errorf("image uses %d bytes, over the %d limit", st.used, cfg.MaxBytes)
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
