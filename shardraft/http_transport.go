package shardraft

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// HTTPTransport sends Raft messages to committed peer URLs. The host can use HTTPS and
// configure authentication on its supplied http.Client/server. The PoC provides
// no peer authentication; group IDs are routing checks, not credentials.
type HTTPTransport struct {
	mu        sync.RWMutex
	addresses map[uint64]string
	client    *http.Client
	// Snapshot transfers are bounded by the caller's context, not Client.Timeout.
	snapshotClient *http.Client
}

const snapshotHeader = "X-Oracache-Raft-Snapshot"

// PeerAddress lets NewInstance include legacy constructor addresses in the
// replicated bootstrap metadata, even when Config.Peers omits RaftAddress.
func (t *HTTPTransport) PeerAddress(id uint64) string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.addresses[id]
}

func (t *HTTPTransport) ValidatePeer(peer Peer) error {
	u, err := url.Parse(peer.RaftAddress)
	if err != nil || peer.ID == 0 || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" {
		return fmt.Errorf("peer requires a valid HTTP(S) RaftAddress")
	}
	return nil
}

// SetPeer is invoked only when a committed membership record or snapshot is
// applied. It is safe to call concurrently with existing Send workers.
func (t *HTTPTransport) SetPeer(peer Peer) error {
	if err := t.ValidatePeer(peer); err != nil {
		return err
	}
	t.mu.Lock()
	t.addresses[peer.ID] = peer.RaftAddress
	t.mu.Unlock()
	return nil
}

func NewHTTPTransport(addresses map[uint64]string, client *http.Client) (*HTTPTransport, error) {
	if len(addresses) == 0 {
		return nil, fmt.Errorf("Raft endpoints are required")
	}
	copyOfAddresses := make(map[uint64]string, len(addresses))
	for id, address := range addresses {
		u, err := url.Parse(address)
		if err != nil || id == 0 || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, fmt.Errorf("invalid Raft endpoint for peer %d", id)
		}
		copyOfAddresses[id] = address
	}
	if client == nil {
		client = &http.Client{}
	}
	snapshotClient := *client
	snapshotClient.Timeout = 0
	return &HTTPTransport{addresses: copyOfAddresses, client: client, snapshotClient: &snapshotClient}, nil
}

// SendSnapshot posts the metadata-only message and streams the image. No
// full-size buffer or protobuf body is built on this side.
func (t *HTTPTransport) SendSnapshot(ctx context.Context, group string, to uint64, message []byte, image SnapshotImage) error {
	t.mu.RLock()
	address, exists := t.addresses[to]
	t.mu.RUnlock()
	if !exists {
		return fmt.Errorf("unknown peer %d", to)
	}
	body, length, err := snapshotBody(ctx, message, image)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, body)
	if err != nil {
		body.Close()
		return err
	}
	req.ContentLength = length
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(raftGroupHeader, group)
	req.Header.Set(snapshotHeader, "1")
	response, err := t.snapshotClient.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("peer %d returned HTTP %d", to, response.StatusCode)
	}
	return nil
}

func (t *HTTPTransport) Send(ctx context.Context, group string, to uint64, data []byte) error {
	return t.send(ctx, group, to, data, t.client)
}

func (t *HTTPTransport) send(ctx context.Context, group string, to uint64, data []byte, client *http.Client) error {
	t.mu.RLock()
	address, exists := t.addresses[to]
	t.mu.RUnlock()
	if !exists {
		return fmt.Errorf("unknown peer %d", to)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(raftGroupHeader, group)
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("peer %d returned HTTP %d", to, response.StatusCode)
	}
	return nil
}

// Use the same endpoint and group token as log replication. A proxy or an
// older node returning a generic 2xx must not count as a successful probe.
func (t *HTTPTransport) CheckLearner(ctx context.Context, group string, peer Peer) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, peer.RaftAddress, nil)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return status.Errorf(codes.Unavailable, "probe learner %d: %v", peer.ID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get("X-Oracache-Raft-Peer") != strconv.FormatUint(peer.ID, 10) {
		return status.Errorf(codes.FailedPrecondition, "peer %d must be running in join mode", peer.ID)
	}
	if resp.Header.Get(raftGroupHeader) != group {
		return status.Errorf(codes.FailedPrecondition, "peer %d has a different group or incompatible FSM configuration", peer.ID)
	}
	return nil
}

// RaftHandler is mounted by the host at the exact URLs passed to HTTPTransport.
// It does not create or own a listener. Incoming payloads are size-limited.
func (n *Instance) RaftHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.Header.Get(raftGroupHeader) != "" {
			n.serveIdempotencyCapability(w, r)
			return
		}
		if r.Method == http.MethodHead && n.cfg.Join && n.Status().Running {
			w.Header().Set(raftGroupHeader, n.wireGroup)
			w.Header().Set("X-Oracache-Raft-Peer", strconv.FormatUint(n.cfg.PeerID, 10))
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get(raftGroupHeader) != n.wireGroup {
			http.Error(w, "wrong Raft group or incompatible FSM configuration", http.StatusBadRequest)
			return
		}
		if r.Header.Get(snapshotHeader) != "" {
			n.serveSnapshot(w, r)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, n.cfg.MaxWireBytes)
		data, err := readRaftBody(r.Body, r.ContentLength, n.cfg.MaxWireBytes)
		if err != nil {
			http.Error(w, "invalid message body", http.StatusRequestEntityTooLarge)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), n.cfg.SendTimeout)
		defer cancel()
		if err := n.Step(ctx, r.Header.Get(raftGroupHeader), data); err != nil {
			code := http.StatusServiceUnavailable
			if status.Code(err) == codes.InvalidArgument {
				code = http.StatusBadRequest
			}
			http.Error(w, err.Error(), code)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

// maxExactBodyBytes bounds the declared Content-Length that is trusted to size
// a single exact allocation; a client-controlled header must not be able to
// make the handler allocate up to MaxWireBytes (2 GiB by default) up front.
const maxExactBodyBytes = 256 << 10

// readRaftBody reads an ordinary Raft message body. A known positive length
// within both limit and maxExactBodyBytes is read into one exact-size buffer.
// Unknown or larger lengths use the bounded io.ReadAll path. Any body shorter
// than declared is an error; bytes beyond the declared length are kept, so the
// result is the same as ReadAll would produce. body must already be bounded
// by limit (http.MaxBytesReader).
func readRaftBody(body io.Reader, length, limit int64) ([]byte, error) {
	if length <= 0 || length > limit || length > maxExactBodyBytes {
		return io.ReadAll(body)
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(body, data); err != nil {
		return nil, err
	}
	var probe [1]byte
	k, err := body.Read(probe[:])
	if k == 0 && err == io.EOF {
		return data, nil
	}
	if k == 0 && err != nil {
		return nil, err
	}
	// Extra bytes (or an uninformative empty read): finish with ReadAll.
	rest, err := io.ReadAll(body)
	return append(append(data, probe[:k]...), rest...), err
}

// serveSnapshot receives a streamed snapshot. The body must declare its length.
func (n *Instance) serveSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength <= 0 {
		http.Error(w, "snapshot stream needs a Content-Length", http.StatusLengthRequired)
		return
	}
	// A body that stalls must not hold the transfer slot indefinitely.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(n.snapshotTimeout()))
	r.Body = http.MaxBytesReader(w, r.Body, r.ContentLength)
	err := n.ReceiveSnapshot(r.Context(), r.Header.Get(raftGroupHeader), r.Body, r.ContentLength)
	code := http.StatusServiceUnavailable
	switch status.Code(err) {
	case codes.OK:
		w.WriteHeader(http.StatusNoContent)
		return
	case codes.InvalidArgument, codes.Unimplemented:
		code = http.StatusBadRequest
	case codes.ResourceExhausted:
		code = http.StatusTooManyRequests
	}
	http.Error(w, err.Error(), code)
}
