package ttl

import (
	"context"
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

type readBatchClient struct {
	conn   *grpc.ClientConn
	client spb.ReadBatchServiceClient
}

type Sender struct {
	clients map[string]*readBatchClient
}

func NewSender() *Sender {
	return &Sender{clients: make(map[string]*readBatchClient)}
}

func (s *Sender) Close() {
	for address, client := range s.clients {
		_ = client.conn.Close()
		delete(s.clients, address)
	}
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

	if s.clients == nil {
		s.clients = make(map[string]*readBatchClient)
	}

	keep := make(map[string]bool, len(target.Addresses))
	for _, address := range target.Addresses {
		if address != "" {
			keep[address] = true
		}
	}
	for address, client := range s.clients {
		if !keep[address] {
			_ = client.conn.Close()
			delete(s.clients, address)
		}
	}

	var lastErr error = status.Error(codes.Unavailable, "no master endpoints are available")

	for _, address := range target.Addresses {
		if address == "" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}

		client := s.clients[address]
		if client == nil {
			conn, err := grpc.NewClient(
				address,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(
					grpc.MaxCallSendMsgSize(MaxReadReportBytes),
					grpc.MaxCallRecvMsgSize(MaxReadReportBytes),
				),
			)
			if err != nil {
				lastErr = err
				continue
			}

			client = &readBatchClient{
				conn:   conn,
				client: spb.NewReadBatchServiceClient(conn),
			}
			s.clients[address] = client
		}

		attempt, cancel := context.WithTimeout(ctx, DefaultSendTimeout)
		response, err := client.client.ReportReads(attempt, req)
		cancel()

		if err == nil {
			return response, nil
		}
		lastErr = err
	}

	return nil, lastErr
}
