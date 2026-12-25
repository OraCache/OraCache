package shardraft_test

import (
	"bytes"
	"context"
	"net"
	"sync/atomic"
	"testing"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/internal/cache"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// borrowingMachine counts which Get flavour the Instance dispatched.
type borrowingMachine struct {
	shardraft.StateMachine
	owned, borrowed atomic.Int64
}

func (m *borrowingMachine) Get(ctx context.Context, r *pb.GetRequest, o ...grpc.CallOption) (*pb.GetResponse, error) {
	m.owned.Add(1)
	return m.StateMachine.Get(ctx, r, o...)
}

func (m *borrowingMachine) GetBorrowed(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	m.borrowed.Add(1)
	return m.StateMachine.Get(ctx, r)
}

func newBorrowCluster(t *testing.T, mode shardraft.ReadMode) ([]*shardraft.Instance, []*borrowingMachine) {
	t.Helper()
	network := shardraft.NewMemoryNetwork()
	var nodes []*shardraft.Instance
	var machines []*borrowingMachine
	for i := 0; i < 3; i++ {
		cfg := testConfig(uint64(i+1), 3)
		cfg.ReadMode = mode
		m := &borrowingMachine{StateMachine: shardraft.AdaptCache(cache.New())}
		n, err := shardraft.NewInstance(cfg, m, network)
		if err != nil {
			t.Fatal(err)
		}
		if err := network.Register(n); err != nil {
			t.Fatal(err)
		}
		nodes, machines = append(nodes, n), append(machines, m)
	}
	for _, n := range nodes {
		runNode(t, n)
	}
	return nodes, machines
}

func TestGetBorrowedUsesBorrowingPathOnlyForSingleGet(t *testing.T) {
	for name, mode := range map[string]shardraft.ReadMode{"linearizable": shardraft.Linearizable, "local": shardraft.Local} {
		t.Run(name, func(t *testing.T) {
			nodes, machines := newBorrowCluster(t, mode)
			c := &cluster{nodes: nodes}
			leader := c.leader(t, 0)
			put(t, leader, "k", "value")
			var lm *borrowingMachine
			for i, n := range nodes {
				if n == leader {
					lm = machines[i]
				}
			}
			ctx := context.Background()

			got, err := leader.GetBorrowed(ctx, &pb.GetRequest{Key: "k"})
			if err != nil || got.Status != pb.GetStatus_GET_STATUS_HIT || string(got.Data) != "value" || got.Rev == 0 {
				t.Fatalf("GetBorrowed: %v %v", got, err)
			}
			if lm.borrowed.Load() != 1 || lm.owned.Load() != 0 {
				t.Fatalf("GetBorrowed dispatch: borrowed=%d owned=%d", lm.borrowed.Load(), lm.owned.Load())
			}
			// Public and batch reads must keep owned values.
			if g, err := leader.Get(ctx, &pb.GetRequest{Key: "k"}); err != nil || string(g.Data) != "value" {
				t.Fatalf("Get: %v %v", g, err)
			}
			b, err := leader.BatchGet(ctx, &pb.BatchGetRequest{Items: []*pb.GetRequest{{Key: "k"}, {Key: "nope"}}})
			if err != nil || len(b.Items) != 2 || string(b.Items[0].Data) != "value" || b.Items[1].Status != pb.GetStatus_GET_STATUS_MISS {
				t.Fatalf("BatchGet: %v %v", b, err)
			}
			if lm.borrowed.Load() != 1 || lm.owned.Load() != 3 {
				t.Fatalf("after Get+BatchGet: borrowed=%d owned=%d", lm.borrowed.Load(), lm.owned.Load())
			}
			// Misses, missing versions and validation errors are unchanged.
			if g, err := leader.GetBorrowed(ctx, &pb.GetRequest{Key: "nope"}); err != nil || g.Status != pb.GetStatus_GET_STATUS_MISS {
				t.Fatalf("miss: %v %v", g, err)
			}
			if g, err := leader.GetBorrowed(ctx, &pb.GetRequest{Key: "k", Rev: 999}); err != nil || g.Status != pb.GetStatus_GET_STATUS_VERSION_NOT_FOUND {
				t.Fatalf("version: %v %v", g, err)
			}
			if _, err := leader.GetBorrowed(ctx, &pb.GetRequest{}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("empty key: %v", err)
			}
			// Cancellation is reported like Get.
			cctx, cancel := context.WithCancel(ctx)
			cancel()
			_, e1 := leader.GetBorrowed(cctx, &pb.GetRequest{Key: "k"})
			_, e2 := leader.Get(cctx, &pb.GetRequest{Key: "k"})
			if status.Code(e1) != status.Code(e2) || e1 == nil {
				t.Fatalf("canceled: borrowed %v, get %v", e1, e2)
			}
		})
	}
}

// Non-leader behaviour must match Get in each read mode.
func TestGetBorrowedFollowerMatchesGet(t *testing.T) {
	for name, mode := range map[string]shardraft.ReadMode{"linearizable": shardraft.Linearizable, "local": shardraft.Local} {
		t.Run(name, func(t *testing.T) {
			nodes, _ := newBorrowCluster(t, mode)
			c := &cluster{nodes: nodes}
			leader := c.leader(t, 0)
			written := put(t, leader, "k", "value")
			for _, n := range nodes {
				if n == leader {
					continue
				}
				eventually(t, "follower read mode and revision", func() bool {
					g, err := n.Get(context.Background(), &pb.GetRequest{Key: "k"})
					if mode != shardraft.Local {
						return err != nil
					}
					// A local MISS can succeed before the follower applies the PUT.
					return err == nil && g.Status == pb.GetStatus_GET_STATUS_HIT && g.Rev == written.Rev
				})
				g1, e1 := n.GetBorrowed(context.Background(), &pb.GetRequest{Key: "k"})
				g2, e2 := n.Get(context.Background(), &pb.GetRequest{Key: "k"})
				if status.Code(e1) != status.Code(e2) || (e1 == nil) != (e2 == nil) {
					t.Fatalf("errors differ: %v vs %v", e1, e2)
				}
				if e1 == nil && !bytes.Equal(g1.Data, g2.Data) {
					t.Fatalf("data differs: %q vs %q", g1.Data, g2.Data)
				}
			}
		})
	}
}

// A machine without GetBorrowed still serves GetBorrowed, with owned data.
func TestGetBorrowedFallsBackWithoutBorrowingMachine(t *testing.T) {
	c := newCluster(t, shardraft.Linearizable)
	leader := c.leader(t, 0)
	put(t, leader, "k", "value")
	g, err := leader.GetBorrowed(context.Background(), &pb.GetRequest{Key: "k"})
	if err != nil || string(g.Data) != "value" {
		t.Fatalf("%v %v", g, err)
	}
}

// mutateResponses models hostile middleware: it scribbles over the Data of any
// Get response before it is marshalled.
func mutateResponses(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	resp, err := h(ctx, req)
	if g, ok := resp.(*pb.GetResponse); ok {
		for i := range g.Data {
			g.Data[i] = '!'
		}
	}
	return resp, err
}

// TestPlainGatewayServerOwnsValuesForMutatingMiddleware pins the exported
// boundary: GatewayServer never borrows, so mutable middleware is harmless.
func TestPlainGatewayServerOwnsValuesForMutatingMiddleware(t *testing.T) {
	nodes, machines := newBorrowCluster(t, shardraft.Linearizable)
	c := &cluster{nodes: nodes}
	leader := c.leader(t, 0)
	put(t, leader, "k", "precious")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(mutateResponses))
	pb.RegisterCacheGatewayServer(srv, shardraft.GatewayServer(leader))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := pb.NewCacheGatewayClient(conn)

	for i := 0; i < 2; i++ {
		g, err := client.Get(context.Background(), &pb.GetRequest{Key: "k"})
		if err != nil || string(g.Data) != "!!!!!!!!" {
			t.Fatalf("wire response %q err %v", g.GetData(), err)
		}
	}
	for i, n := range nodes {
		if n == leader {
			if machines[i].borrowed.Load() != 0 {
				t.Fatal("GatewayServer must not use the borrowing path")
			}
		}
	}
	if g, err := leader.Get(context.Background(), &pb.GetRequest{Key: "k"}); err != nil || string(g.Data) != "precious" {
		t.Fatalf("stored value corrupted by middleware: %q %v", g.GetData(), err)
	}
}
