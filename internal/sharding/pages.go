package sharding

import (
	"bytes"
	"context"
	"maps"
	"slices"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A single key (all retained revisions), receipt or event can exceed the
// target, never the existing hard image limit.
const pageBytes = 512 << 10

type exportPage struct {
	arena    *store.Image
	metadata *spb.Image
}

// Freeze references, not values. Each metadata prefix is itself a valid
// checkpoint: its sequence ends at the last pending event included so far.
func capturePages(id uint32, b *bucket) ([]exportPage, error) {
	arenas, err := b.data.CapturePages(func(k string) bool { return bucketID(k) == id }, pageBytes, imageBytes-32)
	if err != nil {
		return nil, status.Error(codes.ResourceExhausted, "bucket key exceeds transfer limit")
	}
	var pages []exportPage
	stream := b.stream
	meta := &spb.Image{Stream: &spb.Stream{Sequence: stream.Sequence - uint64(len(stream.Pending))}}
	meta.Stream.ProtoReflect().SetUnknown(stream.ProtoReflect().GetUnknown())
	size := proto.Size(meta) + 32
	flush := func() {
		pages = append(pages, exportPage{metadata: meta})
		meta = &spb.Image{Stream: &spb.Stream{Sequence: meta.Stream.Sequence}}
		size = 32
	}
	for _, e := range stream.Pending {
		n := proto.Size(e) + 6
		if size+n > pageBytes && len(meta.Stream.Pending) != 0 {
			flush()
		}
		meta.Stream.Pending = append(meta.Stream.Pending, e)
		meta.Stream.Sequence++
		size += n
	}
	for _, key := range slices.Sorted(maps.Keys(b.receipts)) {
		receipt := b.receipts[key]
		n := len(key) + proto.Size(receipt) + 18
		if size+n > pageBytes && (len(meta.Stream.Pending) != 0 || len(meta.Receipts) != 0) {
			flush()
		}
		if meta.Receipts == nil {
			meta.Receipts = make(map[string]*spb.Receipt)
		}
		meta.Receipts[key] = receipt
		size += n
	}
	if int64(size)+arenas[0].Size() > pageBytes && (len(meta.Stream.Pending) != 0 || len(meta.Receipts) != 0) {
		flush()
	}
	for _, arena := range arenas {
		pages = append(pages, exportPage{arena: arena, metadata: meta})
		meta = nil
	}
	for _, p := range pages {
		size := int64(proto.Size(p.metadata))
		if p.arena != nil {
			size += p.arena.Size() + 6
		}
		if size > imageBytes {
			return nil, status.Error(codes.ResourceExhausted, "bucket metadata record exceeds transfer limit")
		}
	}
	return pages, nil
}

func (m *machine) page(num uint32) (*spb.Result, error) {
	if num == 0 || num > uint32(len(m.pages)) {
		return nil, status.Error(codes.Aborted, "export view lost; restart copy")
	}
	p := m.pages[num-1]
	img := &spb.Image{Stream: p.metadata.GetStream(), Receipts: p.metadata.GetReceipts()}
	if p.arena != nil {
		var buf bytes.Buffer
		buf.Grow(int(p.arena.Size()))
		if err := p.arena.WriteImage(context.Background(), &buf); err != nil {
			return nil, err
		}
		img.Store = buf.Bytes()
	}
	return &spb.Result{Journal: &spb.Journal{Snapshot: img, Position: m.base, Page: num, Pages: uint32(len(m.pages))}}, nil
}

func (m *machine) importPage(t *spb.Transfer, j *spb.Journal) error {
	img := j.Snapshot
	if j.Page == 0 || j.Page > j.Pages || j.Sealed || len(j.Changes) != 0 || proto.Size(img) > imageBytes {
		return invalid
	}
	b := m.staging
	if b != nil {
		// A delayed page must never roll back catch-up.
		if m.nextPage == 0 {
			return nil
		}
		if j.Position != m.applied || j.Pages != m.totalPages || j.Page > m.nextPage {
			return fenced
		}
		if j.Page < m.nextPage {
			return nil
		}
	} else if j.Page != 1 {
		return fenced
	}
	if len(img.Store) == 0 && (j.Page == j.Pages || img.Stream == nil) {
		return invalid
	}
	var part *bucket
	if img.Stream != nil {
		var err error
		part, err = m.restoreBucket(t.Bucket, img)
		if err != nil {
			return invalid
		}
	} else if len(img.Receipts) != 0 || b == nil {
		return invalid
	}
	if b == nil {
		data, err := store.New(m.data.Config())
		if err != nil {
			return invalid
		}
		b, part = part, nil
		b.data = data
		// Later ACKs clear the slice, not the frozen sender's references.
		b.stream = freezeStream(b.stream)
	} else if part != nil {
		s := part.stream
		overBudget := m.target != "" && b.pendingBytes+part.pendingBytes+streamHeaderSize(b.stream, s.Sequence) > m.bucketBytes
		if s.Sequence-uint64(len(s.Pending)) != b.stream.Sequence || overBudget || part.receiptBytes > m.receiptLimit-b.receiptBytes {
			return invalid
		}
		for id := range part.receipts {
			if b.receipts[id] != nil {
				return invalid
			}
		}
	}
	if len(img.Store) != 0 {
		if err := b.data.AppendPage(img.Store, func(k string) bool { return bucketID(k) == t.Bucket }); err != nil {
			return invalid
		}
	}
	if part != nil {
		b.stream.Sequence = part.stream.Sequence
		b.stream.Pending = append(b.stream.Pending, part.stream.Pending...)
		b.pendingBytes += part.pendingBytes
		if b.receipts == nil {
			b.receipts = part.receipts
		} else {
			maps.Copy(b.receipts, part.receipts)
		}
		b.receiptBytes += part.receiptBytes
	}
	m.transfer, m.staging, m.applied = t, b, j.Position
	if j.Page == j.Pages {
		m.nextPage, m.totalPages = 0, 0
	} else {
		m.nextPage, m.totalPages = j.Page+1, j.Pages
	}
	return nil
}
