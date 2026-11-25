package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"trailhandoff/internal/model"
)

const Exchange = "trailhandoff.work.v1"

func Queue(owner string) string { return "trailhandoff." + owner + ".v1" }

type boundedConn struct {
	net.Conn
}

func (c boundedConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(4 * time.Second)); err != nil {
		return 0, err
	}
	n, err := c.Conn.Write(p)
	if clear := c.SetWriteDeadline(time.Time{}); err == nil {
		err = clear
	}
	return n, err
}

func connect(ctx context.Context, address string) (*amqp.Connection, error) {
	dialer := net.Dialer{Timeout: 3 * time.Second}
	return amqp.DialConfig(address, amqp.Config{
		Heartbeat: 5 * time.Second,
		Dial: func(network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				conn.Close()
				return nil, err
			}
			return boundedConn{Conn: conn}, nil
		},
	})
}

func topology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(Exchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	for _, owner := range []string{model.Legacy, model.Modern} {
		queue := Queue(owner)
		if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
			return err
		}
		if err := ch.QueueBind(queue, owner, Exchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

func Decode(body []byte) (model.Hint, error) {
	h := model.Hint{}
	if len(body) == 0 || len(body) > 2048 {
		return h, model.Fail("invalid", "routing frame exceeds size limit")
	}
	input := json.NewDecoder(bytes.NewReader(body))
	input.DisallowUnknownFields()
	if err := input.Decode(&h); err != nil {
		return h, err
	}
	if err := input.Decode(new(any)); !errors.Is(err, io.EOF) {
		return h, model.Fail("invalid", "routing frame contains trailing data")
	}
	return h, h.Validate()
}

type publisher struct {
	conn     *amqp.Connection
	channel  *amqp.Channel
	returned <-chan amqp.Return
}

func openPublisher(ctx context.Context, address string) (*publisher, error) {
	conn, err := connect(ctx, address)
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err == nil {
		err = topology(ch)
	}
	if err == nil {
		err = ch.Confirm(false)
	}
	if err != nil {
		_ = conn.CloseDeadline(time.Now().Add(time.Second))
		return nil, err
	}
	return &publisher{conn: conn, channel: ch, returned: ch.NotifyReturn(make(chan amqp.Return, 1))}, nil
}

func (p *publisher) publish(ctx context.Context, hint model.Hint) error {
	if err := hint.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(hint)
	if err != nil {
		return err
	}
	confirm, err := p.channel.PublishWithDeferredConfirmWithContext(ctx, Exchange, hint.Owner, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: body,
		MessageId: hint.CommandID,
	})
	if err != nil {
		return err
	}
	accepted, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	select {
	case returned, ok := <-p.returned:
		if !ok {
			return errors.New("broker return listener closed before confirmation")
		}
		return fmt.Errorf("hint %s unroutable: %d %s", returned.MessageId, returned.ReplyCode, returned.ReplyText)
	default:
	}
	if !accepted {
		return errors.New("broker did not confirm publish")
	}
	return nil
}

func (p *publisher) close() {
	_ = p.conn.CloseDeadline(time.Now().Add(time.Second))
}

func Sleep(ctx context.Context, delay time.Duration) bool {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
