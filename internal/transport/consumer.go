package transport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"trailhandoff/internal/model"
)

type Consumer struct {
	Address   string
	Owner     string
	Worker    string
	Parallel  int
	Log       *slog.Logger
	Connected func(bool)
}

type Deliver func(context.Context, model.Hint)
type Reject func(error)

func (c Consumer) Run(ctx context.Context, deliver Deliver, reject Reject) {
	for ctx.Err() == nil {
		if err := c.session(ctx, deliver, reject); err != nil && ctx.Err() == nil {
			c.Log.Warn("consumer reconnecting", "worker", c.Worker, "error", err)
		}
		if !Sleep(ctx, time.Second) {
			return
		}
	}
}

func (c Consumer) session(ctx context.Context, deliver Deliver, reject Reject) error {
	conn, err := connect(ctx, c.Address)
	if err != nil {
		return err
	}
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := topology(ch); err != nil {
		return err
	}
	if err := ch.Qos(c.Parallel, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(Queue(c.Owner), c.Worker, false, false, false, false, nil)
	if err != nil {
		return err
	}
	c.Log.Info("consumer active", "worker", c.Worker, "owner", c.Owner, "parallel", c.Parallel)
	if c.Connected != nil {
		c.Connected(true)
		defer c.Connected(false)
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	lost := ch.NotifyClose(make(chan *amqp.Error, 1))
	exited := make(chan error, c.Parallel)
	var workers sync.WaitGroup
	for i := 0; i < c.Parallel; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			exited <- c.receive(child, deliveries, deliver, reject)
		}()
	}
	select {
	case <-ctx.Done():
		err = ctx.Err()
	case cause, ok := <-lost:
		err = amqp.ErrClosed
		if ok {
			err = cause
		}
	case err = <-exited:
	}
	cancel()
	workers.Wait()
	return err
}

func (c Consumer) receive(ctx context.Context, deliveries <-chan amqp.Delivery, deliver Deliver, reject Reject) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case item, ok := <-deliveries:
			if !ok {
				return errors.New("broker delivery stream closed")
			}
			hint, err := Decode(item.Body)
			if err == nil && (hint.Owner != c.Owner || item.MessageId != hint.CommandID) {
				err = fmt.Errorf("routing frame identity disagrees with delivery")
			}
			if err != nil {
				reject(err)
				if err := item.Reject(false); err != nil {
					return err
				}
				continue
			}
			deliver(ctx, hint)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// The database holds the pending command even if this hint is lost.
			if err := item.Ack(false); err != nil {
				return err
			}
		}
	}
}
