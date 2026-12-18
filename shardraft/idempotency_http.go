package shardraft

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

const raftGroupHeader = "X-Oracache-Raft-Group"

func (t *HTTPTransport) probeIdempotency(ctx context.Context, group string, peer Peer) (capabilitySample, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, peer.RaftAddress, nil)
	if err != nil {
		return capabilitySample{}, err
	}
	req.Header.Set(raftGroupHeader, group)
	// Never accept a capability statement from a redirect target.
	client := *t.client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(req)
	if err != nil {
		return capabilitySample{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return capabilitySample{}, errors.New("peer did not confirm idempotency capability")
	}
	var sample capabilitySample
	err = json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&sample)
	return sample, err
}

func (n *Instance) serveIdempotencyCapability(w http.ResponseWriter, r *http.Request) {
	if n.cfg.IdempotencyPolicy == "" || r.Header.Get(raftGroupHeader) != n.cfg.GroupID || !n.Status().Running {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	now := time.Now()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(capabilitySample{
		Policy: n.cfg.IdempotencyPolicy, PeerID: n.cfg.PeerID,
		Wall: now.UTC(), Stable: clockStable(n.clockAnchor, now),
	})
}

func (n *Instance) membershipCapability(ctx context.Context, c MembershipChange) bool {
	prober, ok := n.transport.(idempotencyProber)
	if !ok || n.cfg.IdempotencyPolicy == "" {
		return false
	}
	var peer Peer
	switch c.Action {
	case "add-learner":
		peer = c.Peer
		if transport, ok := n.transport.(MembershipTransport); !ok || transport.ValidatePeer(peer) != nil {
			return false
		}
	case "promote", "replace":
		for _, member := range n.Membership().Members {
			if member.ID == c.PeerID && member.Learner {
				peer = member.Peer
				break
			}
		}
	default:
		return false
	}
	if peer.ID == 0 {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, idempotencyTick)
	defer cancel()
	sample, err := prober.probeIdempotency(probeCtx, n.cfg.GroupID, peer)
	return err == nil && sample.PeerID == peer.ID && sample.Policy == n.cfg.IdempotencyPolicy
}
