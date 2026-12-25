package gateway_test

import (
	"bytes"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/bidi"
	"github.com/OraCache/oracache/internal/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type brokenPipe struct {
	bidi.UnimplementedPipeServer
	writes atomic.Int32
	budget atomic.Int64
	closed chan struct{}
}

func (p *brokenPipe) Run(s bidi.Pipe_RunServer) error {
	x, err := s.Recv()
	if err != nil {
		return err
	}
	if x.Put != nil {
		p.writes.Add(1)
		return status.Error(codes.Unavailable, "lost reply after apply")
	}
	p.budget.Store(x.TimeoutNs)
	// Return concurrent GETs in reverse order, with the expired reply in between.
	y, err := s.Recv()
	if err != nil {
		return err
	}
	z, err := s.Recv()
	if err != nil {
		return err
	}
	for _, req := range []*bidi.Request{z, x, y} {
		if err := s.Send(&bidi.Reply{Id: req.Id, Get: &pb.GetResponse{Data: []byte(req.Get.GetKey())}}); err != nil {
			return err
		}
	}
	<-s.Context().Done()
	close(p.closed)
	return s.Context().Err()
}

func TestBidiInterruptedPutAndLateReply(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	p := &brokenPipe{closed: make(chan struct{})}
	bidi.RegisterPipeServer(server, p)
	go server.Serve(lis)
	defer server.Stop()
	cfg := forwarderConfig()
	cfg.Nodes = cfg.Nodes[:1]
	cfg.Nodes[0].Address = lis.Addr().String()
	cfg.Partitions[0].ReplicaNodeIDs = []string{"n1"}
	router, err := gateway.NewRouter("r")
	if err != nil {
		t.Fatal(err)
	}
	if err := router.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	f := &gateway.Forwarder{Router: router, Bidi: true, Backoff: time.Millisecond}
	defer f.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := f.Put(ctx, &pb.PutRequest{Key: "x"}); status.Code(err) != codes.Unavailable || p.writes.Load() != 1 {
		t.Fatalf("PUT: %v, writes=%d", err, p.writes.Load())
	}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if _, err := f.Get(short, &pb.GetRequest{Key: "old"}); err == nil || short.Err() == nil {
		t.Fatalf("expected timeout: %v", err)
	}
	if d := time.Duration(p.budget.Load()); d <= 0 || d > 100*time.Millisecond {
		t.Fatalf("GET budget: %v", d)
	}
	done := make(chan bool, 2)
	for _, key := range []string{"first", "second"} {
		go func() {
			out, err := f.Get(ctx, &pb.GetRequest{Key: key})
			done <- err == nil && string(out.GetData()) == key
		}()
	}
	for range 2 {
		if !<-done {
			t.Error("reopened GET failed or received another call's reply")
		}
	}
	f.Close()
	select {
	case <-p.closed:
	case <-ctx.Done():
		t.Fatal("stream still open after Close")
	}
}

type hitPipe struct {
	bidi.UnimplementedPipeServer
	route     []byte
	duplicate bool
}

func (p hitPipe) Run(s bidi.Pipe_RunServer) error {
	data := bytes.Repeat([]byte{7}, 10<<10)
	var prev *bidi.Reply
	for {
		x, err := s.Recv()
		if err != nil {
			return err
		}
		if !bytes.Equal(x.Route, p.route) {
			return status.Error(codes.InvalidArgument, "wrong route")
		}
		if p.duplicate && prev != nil {
			if err := s.Send(prev); err != nil {
				return err
			}
		}
		prev = &bidi.Reply{Id: x.Id, Get: &pb.GetResponse{Status: pb.GetStatus_GET_STATUS_HIT, Rev: x.Id, Data: data}}
		if x.Put != nil {
			prev = &bidi.Reply{Id: x.Id, Put: &pb.PutResponse{Status: pb.PutStatus_PUT_STATUS_OK, Rev: x.Id}}
		}
		if err := s.Send(prev); err != nil {
			return err
		}
	}
}

func hitForwarder(t testing.TB, duplicate bool) *gateway.Forwarder {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg, top := shardView("0", 1)
	cfg.Nodes[0].Address = lis.Addr().String()
	router, err := gateway.NewRouter("eu")
	if err != nil {
		t.Fatal(err)
	}
	if err := router.ApplyTopology(cfg, top); err != nil {
		t.Fatal(err)
	}
	route, err := proto.Marshal(top.Current["eu"].Buckets[0])
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	bidi.RegisterPipeServer(server, hitPipe{route: route, duplicate: duplicate})
	go server.Serve(lis)
	t.Cleanup(server.Stop)
	f := &gateway.Forwarder{Router: router, Bidi: true, MaxAttempts: 1}
	t.Cleanup(f.Close)
	return f
}

func TestBidiDuplicateReplyAndRoute(t *testing.T) {
	f := hitForwarder(t, true)
	req := &pb.GetRequest{Key: "x"}
	ctx := metadata.AppendToOutgoingContext(t.Context(), "oracache-route-bin", "extra")
	if _, err := f.Get(ctx, req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("duplicate route: %v", err)
	}
	for id := uint64(1); id <= 4; id++ {
		out, err := f.Get(t.Context(), req)
		if err != nil || out.GetRev() != id || len(out.GetData()) != 10<<10 || out.Data[0] != 7 {
			t.Fatalf("GET %d: rev=%d err=%v", id, out.GetRev(), err)
		}
		out.Data[0] = 0
	}
	out, err := f.Put(t.Context(), &pb.PutRequest{Key: "x"})
	if err != nil || out.GetRev() != 5 {
		t.Fatalf("PUT: rev=%d err=%v", out.GetRev(), err)
	}
}

func BenchmarkBidiGet10KiB(b *testing.B) {
	f := hitForwarder(b, false)
	req := &pb.GetRequest{Key: "x"}
	ctx := b.Context()
	if _, err := f.Get(ctx, req); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		out, err := f.Get(ctx, req)
		if err != nil || len(out.GetData()) != 10<<10 {
			b.Fatalf("GET: len=%d err=%v", len(out.GetData()), err)
		}
	}
}
