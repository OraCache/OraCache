package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"time"

	rpb "github.com/OraCache/oracache/gen/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type warmupLink struct {
	rtt  time.Duration
	mbps int
}

type warmupNetwork struct {
	name   string
	from   [2]warmupLink
	outbox warmupLink
}

func warmupNetworkFor(name string) (warmupNetwork, error) {
	regional := warmupLink{rtt: 40 * time.Millisecond, mbps: 200}
	switch name {
	case "":
		return warmupNetwork{}, nil
	case "loopback":
		return warmupNetwork{name: name}, nil
	case "source-a":
		return warmupNetwork{name: name, from: [2]warmupLink{{rtt: time.Millisecond, mbps: 1000}, regional}, outbox: regional}, nil
	case "source-c", "source-c-slow-outbox":
		profile := warmupNetwork{name: name, from: [2]warmupLink{{rtt: 25 * time.Millisecond, mbps: 300}, {rtt: 75 * time.Millisecond, mbps: 100}}, outbox: regional}
		if name == "source-c-slow-outbox" {
			profile.outbox = warmupLink{rtt: 80 * time.Millisecond, mbps: 100}
		}
		return profile, nil
	default:
		return warmupNetwork{}, fmt.Errorf("unknown warmup network profile %q", name)
	}
}

func (l warmupLink) transmit(bytes int64) time.Duration {
	if l.mbps == 0 {
		return 0
	}
	return time.Duration(float64(bytes) * float64(8*time.Second) / (float64(l.mbps) * 1e6))
}

func waitWarmupNetwork(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// A response pays one RTT, then its body streams at the configured bit rate.
// Pacing uses total bytes, so each chunk does not pay an extra RTT.
func serveWarmupObject(path string, link warmupLink) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		file, err := os.Open(path)
		if err != nil {
			http.Error(w, "could not open warmup object", http.StatusInternalServerError)
			return
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil {
			http.Error(w, "could not stat warmup object", http.StatusInternalServerError)
			return
		}
		if err := waitWarmupNetwork(req.Context(), link.rtt); err != nil {
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
		body := &warmupPacedBody{source: file, ctx: req.Context(), link: link, start: time.Now()}
		_, _ = io.Copy(w, body)
	}))
}

type warmupPacedBody struct {
	source io.Reader
	ctx    context.Context
	link   warmupLink
	start  time.Time
	sent   int64
}

func (b *warmupPacedBody) Read(buf []byte) (int, error) {
	n, err := b.source.Read(buf)
	b.sent += int64(n)
	if waitErr := waitWarmupNetwork(b.ctx, time.Until(b.start.Add(b.link.transmit(b.sent)))); waitErr != nil {
		return 0, waitErr
	}
	return n, err
}

type warmupObservedInput struct {
	io.ReadCloser
	end   time.Time
	bytes int64
}

func (r *warmupObservedInput) Read(buf []byte) (int, error) {
	n, err := r.ReadCloser.Read(buf)
	r.bytes += int64(n)
	if err == io.EOF && r.end.IsZero() {
		r.end = time.Now()
	}
	return n, err
}

func readWarmupObject(ctx context.Context, server *httptest.Server) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		return nil, err
	}
	response, err := server.Client().Do(req)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		response.Body.Close()
		return nil, fmt.Errorf("snapshot source: %s", response.Status)
	}
	return response.Body, nil
}

type warmupReplicationProxy struct {
	rpb.UnimplementedReplicationServiceServer
	link   warmupLink
	target rpb.ReplicationServiceClient
}

// Real sender and receiver retain their normal behavior. An event pays half
// the link RTT plus payload transfer before B applies it and the return half
// before the sender receives the acknowledgement.
func (p warmupReplicationProxy) Replicate(ctx context.Context, req *rpb.ReplicateRequest) (*rpb.ReplicateResponse, error) {
	if err := waitWarmupNetwork(ctx, p.link.rtt/2+p.link.transmit(int64(proto.Size(req)))); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	result, err := p.target.Replicate(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := waitWarmupNetwork(ctx, p.link.rtt/2+p.link.transmit(int64(proto.Size(result)))); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return result, nil
}

func (p warmupReplicationProxy) InstallSnapshot(ctx context.Context, req *rpb.InstallSnapshotRequest) (*rpb.InstallSnapshotResponse, error) {
	if err := waitWarmupNetwork(ctx, p.link.rtt/2+p.link.transmit(int64(proto.Size(req)))); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	result, err := p.target.InstallSnapshot(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := waitWarmupNetwork(ctx, p.link.rtt/2+p.link.transmit(int64(proto.Size(result)))); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return result, nil
}

func serveWarmupReplicationLink(listener net.Listener, target *grpc.ClientConn, link warmupLink) *grpc.Server {
	server := grpc.NewServer(grpc.MaxRecvMsgSize(16 << 20))
	rpb.RegisterReplicationServiceServer(server, warmupReplicationProxy{link: link, target: rpb.NewReplicationServiceClient(target)})
	go server.Serve(listener)
	return server
}
