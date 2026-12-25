package ttl

import (
	"context"
	"slices"
	"sync"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	DefaultSendTimeout = time.Second
	MaxReadReportBytes = 16 << 20
)

type Target struct {
	Region    string
	GroupID   string
	Addresses []string
}

type endpoint struct {
	group, address string
}

type Sender struct {
	mu    sync.Mutex
	conns map[endpoint]*grpc.ClientConn
}

func NewSender() *Sender {
	return &Sender{conns: make(map[endpoint]*grpc.ClientConn)}
}

func (s *Sender) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ep, conn := range s.conns {
		_ = conn.Close()
		delete(s.conns, ep)
	}
}

// A target only describes the membership of its own group.
func (s *Sender) prune(target Target) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ep, conn := range s.conns {
		if ep.group == target.GroupID && !slices.Contains(target.Addresses, ep.address) {
			_ = conn.Close()
			delete(s.conns, ep)
		}
	}
}

func (s *Sender) client(ep endpoint) (spb.ReadBatchServiceClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if conn := s.conns[ep]; conn != nil {
		return spb.NewReadBatchServiceClient(conn), nil
	}
	conn, err := grpc.NewClient(ep.address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(MaxReadReportBytes),
			grpc.MaxCallRecvMsgSize(MaxReadReportBytes),
		),
	)
	if err != nil {
		return nil, err
	}
	if s.conns == nil {
		s.conns = make(map[endpoint]*grpc.ClientConn)
	}
	s.conns[ep] = conn
	return spb.NewReadBatchServiceClient(conn), nil
}

func (s *Sender) Send(ctx context.Context, target Target, req *spb.ReportReadsRequest) (*spb.ReportReadsResponse, error) {
	if req == nil ||
		req.TargetRegion != target.Region ||
		req.TargetGroupId != target.GroupID {
		return nil, status.Error(
			codes.InvalidArgument,
			"read report does not match the selected target",
		)
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	s.prune(target)
	var lastErr error = status.Error(codes.Unavailable, "no master endpoints are available")

	for _, address := range target.Addresses {
		if address == "" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}

		client, err := s.client(endpoint{target.GroupID, address})
		if err != nil {
			lastErr = err
			continue
		}

		attempt, cancel := context.WithTimeout(ctx, DefaultSendTimeout)
		response, err := client.ReportReads(attempt, req)
		cancel()

		if err == nil {
			return response, nil
		}
		lastErr = err
	}

	return nil, lastErr
}
