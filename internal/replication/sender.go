// Package replication implements stream state and the network relay. The sender
// reads and acknowledges events through the source Raft instance.
package replication

import (
	"context"
	"fmt"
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

type Source interface {
	Status() shardraft.Status
	ReadOutbox(context.Context) (*pb.ReadOutboxResponse, error)
	AckOutbox(context.Context, uint64) error
}

// BucketSource reads a contiguous batch through Raft and returns its
// owner-fenced ACK. Destination addresses come from the target region's map.
type BucketSource interface {
	Status() shardraft.Status
	Next(context.Context) (*pb.ReplicateRequest, []string, func(context.Context) error, error)
	Refresh()
}

type Sender struct {
	buckets          BucketSource
	source           Source
	sourceRegion     string
	targetRegion     string
	streamID         string
	shardID          uint32
	resolveAddresses func() []string
	logger           *slog.Logger
	mu               sync.Mutex
	clients          map[string]*senderClient
	closed           bool
}

type senderClient struct {
	group  string
	conn   *grpc.ClientConn
	client pb.ReplicationServiceClient
}

func NewBucketSender(source BucketSource, logger *slog.Logger) *Sender {
	return &Sender{buckets: source, logger: logger, clients: make(map[string]*senderClient)}
}

func NewSender(source Source, sourceRegion, targetRegion, streamID string, shardID uint32, resolveAddresses func() []string, logger *slog.Logger) (*Sender, error) {
	if resolveAddresses == nil {
		return nil, fmt.Errorf("replication: address resolver is required")
	}
	s := &Sender{
		source:           source,
		sourceRegion:     sourceRegion,
		targetRegion:     targetRegion,
		streamID:         streamID,
		shardID:          shardID,
		resolveAddresses: resolveAddresses,
		clients:          make(map[string]*senderClient),
		logger:           logger,
	}
	if _, err := s.resolveClients(); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Sender) resolveClients() ([]pb.ReplicationServiceClient, error) {
	return s.clientsFor("", s.resolveAddresses())
}

func (s *Sender) clientsFor(group string, addresses []string) ([]pb.ReplicationServiceClient, error) {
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
		if existing := s.clients[addr]; existing != nil {
			out = append(out, existing.client)
			continue
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20), grpc.MaxCallSendMsgSize(16<<20)))
		if err != nil {
			return nil, fmt.Errorf("replication client: %w", err)
		}
		client := pb.NewReplicationServiceClient(conn)
		s.clients[addr] = &senderClient{group: group, conn: conn, client: client}
		out = append(out, client)
	}
	for addr, client := range s.clients {
		if client.group == group && !keep[addr] {
			_ = client.conn.Close()
			delete(s.clients, addr)
		}
	}
	return out, nil
}

func (s *Sender) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for addr, client := range s.clients {
		_ = client.conn.Close()
		delete(s.clients, addr)
	}
}

func (s *Sender) active() bool {
	var st shardraft.Status
	if s.buckets != nil {
		st = s.buckets.Status()
	} else {
		st = s.source.Status()
	}
	return st.Running && st.Ready && st.Role == "StateLeader"
}

func (s *Sender) next(ctx context.Context) (*pb.ReplicateRequest, []string, func(context.Context) error, error) {
	if s.buckets != nil {
		return s.buckets.Next(ctx)
	}
	pending, err := s.source.ReadOutbox(ctx)
	if err != nil || pending.Entry == nil {
		return nil, nil, nil, err
	}
	req := &pb.ReplicateRequest{SourceRegion: s.sourceRegion, TargetRegion: s.targetRegion, StreamId: s.streamID, ShardId: s.shardID, Entry: pending.Entry}
	return req, s.resolveAddresses(), func(ctx context.Context) error { return s.source.AckOutbox(ctx, pending.Entry.Id) }, nil
}

func (s *Sender) Run(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for s.active() && ctx.Err() == nil {
			req, addresses, ack, err := s.next(ctx)
			if err != nil || req == nil {
				break
			}
			id := req.Entry.GetId()
			if events := req.Batch.GetEvents(); len(events) != 0 {
				id = events[len(events)-1].Sequence
			}
			clients, err := s.clientsFor(req.Destination.GetGroupId(), addresses)
			if err != nil || len(clients) == 0 {
				break
			}
			delivered := false
			for _, client := range clients {
				if !s.active() || ctx.Err() != nil {
					break
				}
				attempt, cancel := context.WithTimeout(ctx, time.Second)
				response, sendErr := client.Replicate(attempt, req)
				cancel()
				if sendErr == nil && response.GetAppliedId() >= id {
					delivered = true
					break
				}
				if s.buckets != nil && status.Code(sendErr) == codes.FailedPrecondition && status.Convert(sendErr).Message() == "STALE_ROUTE" {
					s.buckets.Refresh()
					break
				}
				if sendErr != nil && s.logger != nil {
					s.logger.Debug("replication attempt failed", "id", id, "error", sendErr)
				}
			}
			if !delivered {
				break
			}
			if err := ack(ctx); err != nil {
				break
			}
		}
	}
}
