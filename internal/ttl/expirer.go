package ttl

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	spb "github.com/OraCache/oracache/gen/shardraft/v1"
)

const (
	DefaultExpireInterval = time.Second
	DefaultExpireTimeout  = time.Second
)

type ExpireRaft interface {
	Expire(context.Context, *spb.ExpireRequest) (*spb.ExpireResponse, error)
}

type ExpirerOptions struct {
	Raft      ExpireRaft
	CanExpire func() bool
	Logger    *slog.Logger
}

type Expirer struct {
	opts ExpirerOptions
}

func NewExpirer(opts ExpirerOptions) (*Expirer, error) {
	if opts.Raft == nil || opts.CanExpire == nil {
		return nil, fmt.Errorf("ttl: Raft and expiration callback are required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Expirer{opts: opts}, nil
}

func (e *Expirer) Run(ctx context.Context) {
	ticker := time.NewTicker(DefaultExpireInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if ctx.Err() != nil {
			return
		}
		if !e.opts.CanExpire() {
			continue
		}

		attempt, cancel := context.WithTimeout(ctx, DefaultExpireTimeout)
		_, err := e.opts.Raft.Expire(attempt, &spb.ExpireRequest{
			CutoffUnixMs: time.Now().UnixMilli(),
			Limit:        MaxBatchSize,
		})
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				return
			}
			e.opts.Logger.Debug("expiration batch failed", "error", err)
		}
	}
}
