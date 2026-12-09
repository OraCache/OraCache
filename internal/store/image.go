package store

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
)

// Image is an immutable point-in-time copy of a Store, either captured from a
// live Store (writable) or read from a stream (installable). Encoding, little
// endian, version 1:
//
//	header 64 bytes: "ORACARN1", MaxVersions u32, MaxValueBytes u32,
//	  MaxBytes u64, seq u64, keys u64, records u64, recordBytes u64, orderBytes u64
//	order table, orderBytes: keys from LRU front to back, each [len u32][key]
//	records, recordBytes: the arena records of live versions, copied verbatim in
//	  physical order with adjacent ranges coalesced
//
// Stale and deleted bytes are never written and values are not re-encoded.
type Image struct {
	view                             frozen
	records, recordBytes, orderBytes int64
	size                             int64
	writable                         bool
	detached                         atomic.Pointer[detachedState]
}

type detachedState struct {
	cfg Config
	seq uint64
	state
}

const (
	imageMagic  = "ORACARN1"
	imageHeader = 64
)

// Size is the exact encoded length.
func (img *Image) Size() int64 { return img.size }

// CaptureImage freezes the Store in O(versions). Later writes, deletes,
// eviction and reclamation never change the bytes the image refers to.
func (s *Store) CaptureImage() *Image {
	img := &Image{view: s.freeze(), writable: true}
	for _, k := range img.view.keys {
		img.orderBytes += 4 + int64(len(k.key))
		img.records += int64(len(k.versions))
		for _, v := range k.versions {
			img.recordBytes += int64(v.ref.n)
		}
	}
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
	copy(h[:], imageMagic)
	binary.LittleEndian.PutUint32(h[8:], uint32(img.view.cfg.MaxVersions))
	binary.LittleEndian.PutUint32(h[12:], uint32(img.view.cfg.MaxValueBytes))
	binary.LittleEndian.PutUint64(h[16:], uint64(img.view.cfg.MaxBytes))
	binary.LittleEndian.PutUint64(h[24:], img.view.seq)
	binary.LittleEndian.PutUint64(h[32:], uint64(len(img.view.keys)))
	binary.LittleEndian.PutUint64(h[40:], uint64(img.records))
	binary.LittleEndian.PutUint64(h[48:], uint64(img.recordBytes))
	binary.LittleEndian.PutUint64(h[56:], uint64(img.orderBytes))
	bw.Write(h[:])
	refs := make([]ref, 0, img.records)
	for i, k := range img.view.keys {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		binary.LittleEndian.PutUint32(h[:4], uint32(len(k.key)))
		bw.Write(h[:4])
		bw.WriteString(k.key)
		for _, v := range k.versions {
			refs = append(refs, v.ref)
		}
	}
	slices.SortFunc(refs, func(a, b ref) int {
		return cmp.Or(cmp.Compare(a.seg.id, b.seg.id), cmp.Compare(a.off, b.off))
	})
	var written int64
	for i := 0; i < len(refs); {
		if err := ctx.Err(); err != nil {
			return err
		}
		first, end := refs[i], refs[i].off+refs[i].n
		for i++; i < len(refs) && refs[i].seg == first.seg && refs[i].off == end; i++ {
			end += refs[i].n
		}
		bw.Write(first.seg.buf[first.off:end])
		written += int64(end - first.off)
	}
	if written != img.recordBytes {
		return fmt.Errorf("store: image wrote %d record bytes, want %d", written, img.recordBytes)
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
	img, err := s.readImage(bufio.NewReaderSize(ctxReader{ctx, io.LimitReader(r, size)}, 64<<10), size)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("store: read image: %w", err)
	}
	return img, nil
}

func (s *Store) readImage(r *bufio.Reader, size int64) (*Image, error) {
	cfg := s.cfg
	var h [imageHeader]byte
	if size < imageHeader {
		return nil, errors.New("image shorter than its header")
	}
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	u32, u64 := binary.LittleEndian.Uint32, binary.LittleEndian.Uint64
	if string(h[:8]) != imageMagic {
		return nil, errors.New("bad image magic")
	}
	if u32(h[8:]) != uint32(cfg.MaxVersions) || u32(h[12:]) != uint32(cfg.MaxValueBytes) || u64(h[16:]) != uint64(cfg.MaxBytes) {
		return nil, errors.New("image config differs from store config")
	}
	seq, keys, records, recordBytes, orderBytes := u64(h[24:]), u64(h[32:]), u64(h[40:]), u64(h[48:]), u64(h[56:])
	total := uint64(size - imageHeader)
	if orderBytes > total || recordBytes != total-orderBytes || keys > orderBytes/5 ||
		records < keys || records > keys*uint64(cfg.MaxVersions) || records > recordBytes/recordHeader {
		return nil, errors.New("inconsistent image section lengths")
	}

	st := newState(cfg)
	var maxKey uint64
	for left, i := orderBytes, uint64(0); i < keys; i++ {
		var l [4]byte
		if left < 5 {
			return nil, errors.New("truncated order table")
		}
		if _, err := io.ReadFull(r, l[:]); err != nil {
			return nil, err
		}
		n := uint64(u32(l[:]))
		if n == 0 || n > left-4 {
			return nil, errors.New("invalid key length")
		}
		key := make([]byte, n)
		if _, err := io.ReadFull(r, key); err != nil {
			return nil, err
		}
		if st.entries[string(key)] != nil {
			return nil, errors.New("duplicate key")
		}
		e := &entry{key: string(key)}
		e.elem = st.lru.PushBack(e)
		st.entries[e.key] = e
		left -= 4 + n
		maxKey = max(maxKey, n)
		if i == keys-1 && left != 0 {
			return nil, errors.New("order table has trailing bytes")
		}
	}
	if keys == 0 && orderBytes != 0 {
		return nil, errors.New("order table without keys")
	}

	var count uint64
	for left := recordBytes; left > 0; count++ {
		var rh [recordHeader]byte
		if left < recordHeader {
			return nil, errors.New("truncated record header")
		}
		if _, err := io.ReadFull(r, rh[:]); err != nil {
			return nil, err
		}
		rev, klen, dlen := u64(rh[:]), uint64(u32(rh[8:])), uint64(u32(rh[12:]))
		n := recordHeader + klen + dlen
		if klen == 0 || klen > maxKey || dlen > uint64(cfg.MaxValueBytes) || n > left || n > maxRecord || rev == 0 || rev > seq {
			return nil, errors.New("invalid record")
		}
		seg, off := st.arena.reserve(int(n))
		copy(seg.buf[off:], rh[:])
		if _, err := io.ReadFull(r, seg.buf[off+recordHeader:off+int(n)]); err != nil {
			return nil, err
		}
		e := st.entries[string(seg.buf[off+recordHeader:off+recordHeader+int(klen)])]
		if e == nil {
			return nil, errors.New("record for a key outside the order table")
		}
		e.versions = append(e.versions, stored{Rev: rev, ref: ref{seg, uint32(off), uint32(n)}})
		left -= n
	}
	if count != records {
		return nil, errors.New("record count mismatch")
	}
	for el := st.lru.Front(); el != nil; el = el.Next() {
		e := el.Value.(*entry)
		slices.SortFunc(e.versions, func(a, b stored) int { return cmp.Compare(a.Rev, b.Rev) })
		for i := 1; i < len(e.versions); i++ {
			if e.versions[i-1].Rev == e.versions[i].Rev {
				return nil, fmt.Errorf("key %q repeats a revision", e.key)
			}
		}
		if len(e.versions) == 0 || len(e.versions) > cfg.MaxVersions {
			return nil, fmt.Errorf("key %q has %d versions", e.key, len(e.versions))
		}
		e.size = e.computeSize()
		st.used += e.size
	}
	if st.used > cfg.MaxBytes && !(len(st.entries) == 1 && records == 1) {
		return nil, fmt.Errorf("image uses %d bytes, over the %d limit", st.used, cfg.MaxBytes)
	}
	img := &Image{size: size}
	img.detached.Store(&detachedState{cfg: cfg, seq: seq, state: st})
	return img, nil
}

// RestoreImage atomically replaces the whole state with a detached image. An
// image installs once. On error the Store is unchanged.
func (s *Store) RestoreImage(img *Image) error {
	d := img.detached.Swap(nil)
	if d == nil {
		return errors.New("store: image is not installable")
	}
	if d.cfg != s.cfg {
		return errors.New("store: image config differs from store config")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq, s.state = d.seq, d.state
	return nil
}
