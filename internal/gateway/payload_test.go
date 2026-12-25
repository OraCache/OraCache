package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func hitWire(t testing.TB) []byte {
	t.Helper()
	raw, err := proto.Marshal(&bidi.Reply{Id: 42, Get: &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: 7,
		Data: bytes.Repeat([]byte{9}, 10<<10), LatestRev: 8,
		ExpiresAt: timestamppb.Now(), HardExpiresAt: timestamppb.Now(), ServedBy: &pb.ServedBy{}}})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func BenchmarkPipePayload(b *testing.B) {
	raw := hitWire(b)
	codec := encoding.GetCodecV2("proto")
	wire := mem.BufferSlice{mem.Copy(raw, mem.DefaultBufferPool())}
	defer wire.Free()
	b.Run("proto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var y bidi.Reply
			if err := codec.Unmarshal(wire, &y); err != nil {
				b.Fatal(err)
			}
			out, err := codec.Marshal(y.Get)
			if err != nil {
				b.Fatal(err)
			}
			out.Free()
		}
	})
	b.Run("borrow", func(b *testing.B) {
		c := pipeCodec{codec}
		h := PayloadStats{}
		b.ReportAllocs()
		for b.Loop() {
			ctx := h.TagRPC(b.Context(), &stats.RPCTagInfo{FullMethodName: pb.CacheGateway_Get_FullMethodName})
			var y pipeReply
			if err := c.Unmarshal(wire, &y); err != nil {
				b.Fatal(err)
			}
			y.handoff(ctx)
			y.release()
			out, err := codec.Marshal(y.Get)
			if err != nil {
				b.Fatal(err)
			}
			out.Free()
			h.HandleRPC(ctx, &stats.End{})
		}
	})
}

type checkPool struct {
	mem.BufferPool
	freed int
}

func (p *checkPool) Put(b *[]byte) { p.freed++; clear(*b); p.BufferPool.Put(b) }

func TestPipePayloadLifetime(t *testing.T) {
	raw := hitWire(t)
	var want bidi.Reply
	if err := proto.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	for _, direct := range []bool{false, true} {
		pool := &checkPool{BufferPool: mem.DefaultBufferPool()}
		wire := mem.BufferSlice{mem.Copy(raw, pool)}
		src := wire[0].ReadOnlyData()
		c := pipeCodec{encoding.GetCodecV2("proto")}
		var y pipeReply
		if err := c.Unmarshal(wire, &y); err != nil {
			t.Fatal(err)
		}
		off := bytes.Index(src, want.Get.Data)
		wire.Free()
		if pool.freed != 0 || off < 0 || !proto.Equal(&want, &y.Reply) ||
			&y.Get.Data[0] != &src[off] || cap(y.Get.Data) != len(y.Get.Data) {
			t.Fatal("payload not borrowed or metadata lost")
		}
		ctx, cancel := context.WithCancel(t.Context())
		h := PayloadStats{}
		if !direct {
			ctx = h.TagRPC(ctx, &stats.RPCTagInfo{FullMethodName: pb.CacheGateway_Get_FullMethodName})
		}
		y.handoff(ctx)
		y.release()
		cancel()
		h.HandleRPC(ctx, &stats.OutPayload{})
		if (pool.freed == 1) != direct || !proto.Equal(&want, &y.Reply) {
			t.Fatal("wrong lifetime before End")
		}
		h.HandleRPC(ctx, &stats.End{Error: context.Canceled})
		if pool.freed != 1 {
			t.Fatal("missing release")
		}
	}
}

func TestPipePayloadFallback(t *testing.T) {
	raw := hitWire(t)
	duplicate := protowire.AppendBytes([]byte{8, 42, 34}, []byte{26, 1, 1, 26, 1, 2})
	for _, input := range [][]byte{raw, duplicate, append(bytes.Clone(raw), raw...), {8, 1, 16, 14, 26, 1, 'x'}, {8, 1, 42, 0}, raw[:len(raw)-1], {8, 1, 34, 2, 26, 5}} {
		var want bidi.Reply
		err := proto.Unmarshal(input, &want)
		var got pipeReply
		mid := len(input) / 2
		wire := mem.BufferSlice{mem.SliceBuffer(input[:mid]), mem.SliceBuffer(input[mid:])}
		gotErr := (pipeCodec{encoding.GetCodecV2("proto")}).Unmarshal(wire, &got)
		if (err == nil) != (gotErr == nil) || err == nil && !proto.Equal(&want, &got.Reply) || (got.buf != nil) != bytes.Equal(input, raw) {
			t.Fatalf("len=%d: %v vs %v", len(input), gotErr, err)
		}
		got.release()
	}
}

// A server can deliver a reply (and a duplicate) before Send returns an error.
type racedStream struct {
	bidi.Pipe_RunClient
	start, done chan struct{}
	wire        mem.BufferSlice
	replies     int
}

func (s *racedStream) Send(*bidi.Request) error {
	close(s.start)
	<-s.done
	return errors.New("send failed")
}
func (s *racedStream) RecvMsg(v any) error {
	<-s.start
	if s.replies == 2 {
		close(s.done)
		return io.EOF
	}
	s.replies++
	return (pipeCodec{encoding.GetCodecV2("proto")}).Unmarshal(s.wire, v)
}
func TestPipePayloadDiscard(t *testing.T) {
	pool := &checkPool{BufferPool: mem.DefaultBufferPool()}
	s := &racedStream{start: make(chan struct{}), done: make(chan struct{}), wire: mem.BufferSlice{mem.Copy(hitWire(t), pool)}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	p := (&Forwarder{Bidi: true}).cacheClient(nil).(*pipeClient)
	p.seq = 41
	p.stream = s
	go p.receive()
	if _, err := p.Get(ctx, &pb.GetRequest{}); err == nil {
		t.Fatal("expected error")
	}
	s.wire.Free()
	if pool.freed != 1 || len(p.pending) != 0 {
		t.Fatal("leaked queued or late reply")
	}
}
