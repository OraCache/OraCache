// gateway serves a local, plaintext, in-memory cache gateway.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cache"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newServer() *grpc.Server {
	server := grpc.NewServer(grpc.MaxRecvMsgSize(16<<20), grpc.UnaryInterceptor(requireUnversioned))
	pb.RegisterCacheGatewayServer(server, cache.New())
	return server
}

func requireUnversioned(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var puts []*pb.PutRequest
	switch request := req.(type) {
	case *pb.PutRequest:
		puts = []*pb.PutRequest{request}
	case *pb.BatchPutRequest:
		puts = request.Items
	}
	for _, put := range puts {
		if put != nil && put.Version != nil {
			return nil, status.Error(codes.Unimplemented, "versioned PUT requires a Raft storage node")
		}
	}
	return handler(ctx, req)
}

func main() {
	listen := flag.String("listen", "127.0.0.1:50051", "plaintext gRPC listen address (use port 0 for an ephemeral port)")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected positional arguments")
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	server := newServer()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	// The cache itself has no background work. This goroutine only handles
	// process shutdown, allowing in-flight RPCs to complete before exit.
	go func() { <-signals; server.GracefulStop() }()
	fmt.Printf("listening %s\n", listener.Addr())
	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}
