package gateway

import (
	"bytes"
	"context"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/bidi"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type pipeReply struct {
	bidi.Reply
	buf mem.Buffer
}

func (y *pipeReply) release() {
	if y.buf != nil {
		y.buf.Free()
		y.buf = nil
	}
}

type pipeCodec struct{ encoding.CodecV2 }

func (c pipeCodec) Unmarshal(data mem.BufferSlice, v any) error {
	y, ok := v.(*pipeReply)
	if !ok {
		return c.CodecV2.Unmarshal(data, v)
	}
	buf := data.MaterializeToBuffer(mem.DefaultBufferPool())
	raw := buf.ReadOnlyData()
	if id, get := borrowGet(raw); get != nil {
		y.Id, y.Get, y.buf = id, get, buf
		return nil
	}
	defer buf.Free()
	return proto.Unmarshal(raw, &y.Reply)
}

// Only borrow from Reply{id, get} with exactly one data field. Decode the
// surrounding metadata with protobuf and fall back for other wire layouts.
func borrowGet(raw []byte) (uint64, *pb.GetResponse) {
	if len(raw) == 0 || raw[0] != byte(protowire.EncodeTag(1, protowire.VarintType)) {
		return 0, nil
	}
	id, n := protowire.ConsumeVarint(raw[1:])
	if n < 0 || len(raw) <= n+1 || raw[n+1] != byte(protowire.EncodeTag(4, protowire.BytesType)) {
		return 0, nil
	}
	body, m := protowire.ConsumeBytes(raw[n+2:])
	if m < 0 || m != len(raw)-n-2 {
		return 0, nil
	}
	var data, before, after []byte
	for rest := body; len(rest) > 0; {
		num, typ, size := protowire.ConsumeField(rest)
		if size < 0 {
			return 0, nil
		}
		if num == 3 {
			if data != nil || typ != protowire.BytesType {
				return 0, nil
			}
			_, _, tag := protowire.ConsumeTag(rest)
			data, _ = protowire.ConsumeBytes(rest[tag:])
			before, after = body[:len(body)-len(rest)], rest[size:]
		}
		rest = rest[size:]
	}
	if len(data) == 0 {
		return 0, nil
	}
	get := new(pb.GetResponse)
	merge := proto.UnmarshalOptions{Merge: true}
	if merge.Unmarshal(before, get) != nil || merge.Unmarshal(after, get) != nil {
		return 0, nil
	}
	get.Data = data[:len(data):len(data)]
	return id, get
}

type payloadKey struct{}

// PayloadStats owns a borrowed GET until grpc-go finishes encoding the
// public response, even on cancellation or write failure.
type PayloadStats struct{}

func (PayloadStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if info.FullMethodName == pb.CacheGateway_Get_FullMethodName {
		return context.WithValue(ctx, payloadKey{}, new(mem.Buffer))
	}
	return ctx
}

func (PayloadStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.End); ok {
		if owner, _ := ctx.Value(payloadKey{}).(*mem.Buffer); owner != nil && *owner != nil {
			(*owner).Free()
			*owner = nil
		}
	}
}

func (PayloadStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (PayloadStats) HandleConn(context.Context, stats.ConnStats) {}

func (y *pipeReply) handoff(ctx context.Context) {
	if y.buf == nil {
		return
	}
	if owner, _ := ctx.Value(payloadKey{}).(*mem.Buffer); owner != nil && *owner == nil {
		*owner, y.buf = y.buf, nil
	} else {
		// Direct callers have no End event and may retain the response.
		y.Get.Data = bytes.Clone(y.Get.Data)
	}
}
