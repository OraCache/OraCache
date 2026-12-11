package node

import (
	"context"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
)

const (
	readBatchInterval = 100 * time.Millisecond
	readBatchTimeout  = time.Second
)

func (n *Node) readBatchingActive() bool {
	if n.cfg.TTL <= 0 || n.cfg.Replication.SourceRegion != "" {
		return false
	}

	if n.agent != nil {
		cfg := n.agent.Config()
		if cfg == nil || cfg.MasterRegion() != n.cfg.Region {
			return false
		}
	}

	st := n.inst.Status()
	return st.Running && st.Ready && st.Role == "StateLeader"
}

func (n *Node) runReadBatcher(ctx context.Context) {
	ticker := time.NewTicker(readBatchInterval)
	defer ticker.Stop()

	var pending *spb.TouchBatchRequest

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if !n.readBatchingActive() {
			continue
		}

		if pending == nil {
			events := n.reads.drain(maxTTLBatch)
			if len(events) == 0 {
				continue
			}

			pending = &spb.TouchBatchRequest{
				ExpiresAtUnixMs: time.Now().Add(n.cfg.TTL).UnixMilli(),
				Touches:         make([]*spb.KeyTouch, 0, len(events)),
			}
			for _, event := range events {
				pending.Touches = append(pending.Touches, &spb.KeyTouch{
					Key:         event.Key,
					ObservedRev: event.ObservedRev,
				})
			}
		}

		attempt, cancel := context.WithTimeout(ctx, readBatchTimeout)
		_, err := n.inst.TouchBatch(attempt, pending)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				return
			}
			n.log.Debug("read batch apply failed", "error", err)
			continue
		}

		pending = nil
	}
}
