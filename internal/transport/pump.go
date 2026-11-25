package transport

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"trailhandoff/internal/model"
)

type Dispatch interface {
	Hints(context.Context, int) ([]model.Hint, error)
	MarkPublished(context.Context, model.Hint, time.Duration) error
}

type Pump struct {
	Source  Dispatch
	Address string
	Poll    time.Duration
	Retry   time.Duration
	Log     *slog.Logger

	scans     atomic.Uint64
	published atomic.Uint64
	failures  atomic.Uint64
}

func (p *Pump) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := p.session(ctx); err != nil && ctx.Err() == nil {
			p.failures.Add(1)
			p.Log.Warn("publisher retry", "error", err)
		}
		if !Sleep(ctx, 500*time.Millisecond) {
			return
		}
	}
}

func (p *Pump) Stats() model.PumpStats {
	return model.PumpStats{Scans: p.scans.Load(), Published: p.published.Load(), Errors: p.failures.Load()}
}

func (p *Pump) session(ctx context.Context) error {
	out, err := openPublisher(ctx, p.Address)
	if err != nil {
		return err
	}
	defer out.close()
	lost := out.conn.NotifyClose(make(chan *amqp.Error, 1))
	ticker := time.NewTicker(p.Poll)
	defer ticker.Stop()
	for {
		if err := p.scan(ctx, out); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err, ok := <-lost:
			if !ok {
				return amqp.ErrClosed
			}
			return err
		case <-ticker.C:
		}
	}
}

func (p *Pump) scan(ctx context.Context, out *publisher) error {
	p.scans.Add(1)
	qctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	hints, err := p.Source.Hints(qctx, 32)
	cancel()
	if err != nil {
		return err
	}
	for _, hint := range hints {
		frameCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := out.publish(frameCtx, hint)
		if err == nil {
			p.published.Add(1)
			err = p.Source.MarkPublished(frameCtx, hint, p.Retry)
		}
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}
