// Package replication implements stream state and the network relay. The sender
// reads and acknowledges events through the source Raft instance.
package replication

import (
	"context"
	"log/slog"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/replication/v1"
	"github.com/OraCache/oracache/shardraft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// BucketSource reads a contiguous batch through Raft and returns its
// owner-fenced ACK. Destination addresses come from the target region's map.
type BucketSource interface {
	Status() shardraft.Status
	Next(context.Context) (*pb.ReplicateRequest, []string, func(context.Context) error, error)
	Refresh()
}

type BucketSender struct {
	source  BucketSource
	logger  *slog.Logger
	mu      sync.Mutex
	clients map[string]*bucketClient
	closed  bool
}

type bucketClient struct {
	group  string
	conn   *grpc.ClientConn
	client pb.ReplicationServiceClient
}

func (c *bucketClient) close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

func NewBucketSender(source BucketSource, logger *slog.Logger) *BucketSender {
	return &BucketSender{source: source, logger: logger, clients: make(map[string]*bucketClient)}
}

func (s *BucketSender) clientsFor(group string, addresses []string) ([]pb.ReplicationServiceClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, status.Error(codes.Unavailable, "replication sender closed")
	}
	var out []pb.ReplicationServiceClient
	keep := make(map[string]bool, len(addresses))
	for _, addr := range addresses {
		if addr == "" || keep[addr] {
			continue
		}
		keep[addr] = true
		entry := s.clients[addr]
		if entry == nil {
			// Cache malformed targets until they leave the route. Otherwise
			// every batch would parse and log the same bad address again.
			conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20), grpc.MaxCallSendMsgSize(16<<20)))
			entry = &bucketClient{group: group, conn: conn}
			if err == nil {
				entry.client = pb.NewReplicationServiceClient(conn)
			} else if s.logger != nil {
				s.logger.Warn("skipping invalid replication target", "group", group, "address", addr, "error", err)
			}
			s.clients[addr] = entry
		}
		if entry.client != nil {
			out = append(out, entry.client)
		}
	}
	for addr, client := range s.clients {
		if client.group == group && !keep[addr] {
			client.close()
			delete(s.clients, addr)
		}
	}
	return out, nil
}

func (s *BucketSender) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for addr, client := range s.clients {
		client.close()
		delete(s.clients, addr)
	}
}

func (s *BucketSender) active() bool {
	st := s.source.Status()
	return st.Running && st.Ready && st.Role == "StateLeader"
}

func (s *BucketSender) deliver(ctx context.Context, req *pb.ReplicateRequest, addresses []string) bool {
	events := req.Batch.GetEvents()
	if len(events) == 0 {
		return false
	}
	id := events[len(events)-1].Sequence
	clients, err := s.clientsFor(req.Destination.GetGroupId(), addresses)
	if err != nil {
		return false
	}
	for _, client := range clients {
		if !s.active() || ctx.Err() != nil {
			return false
		}
		attempt, cancel := context.WithTimeout(ctx, time.Second)
		response, err := client.Replicate(attempt, req)
		cancel()
		if err == nil && response.GetAppliedId() >= id {
			return true
		}
		if status.Code(err) == codes.FailedPrecondition && status.Convert(err).Message() == "STALE_ROUTE" {
			s.source.Refresh()
			return false
		}
		if err != nil && s.logger != nil {
			s.logger.Debug("replication attempt failed", "id", id, "error", err)
		}
	}
	return false
}

func (s *BucketSender) Run(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for s.active() && ctx.Err() == nil {
			req, addresses, ack, err := s.source.Next(ctx)
			if err != nil || req == nil || !s.deliver(ctx, req, addresses) {
				break
			}
			if err := ack(ctx); err != nil {
				break
			}
		}
	}
}
