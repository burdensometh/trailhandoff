package api

import (
	"context"
	"net/http"

	"trailhandoff/internal/model"
)

func (c *Client) Device(ctx context.Context, id string) (model.Device, error) {
	return request[model.Device](ctx, c, http.MethodGet, "/v1/devices/"+id, nil, nil)
}

func (c *Client) RegisterLane(ctx context.Context, lane model.LaneInput) (model.Lane, error) {
	return request[model.Lane](ctx, c, http.MethodPost, "/v1/lanes", nil, lane)
}

func (c *Client) RegisterDevice(ctx context.Context, in model.DeviceInput) (model.Device, error) {
	return request[model.Device](ctx, c, http.MethodPost, "/v1/devices", nil, in)
}

func (c *Client) Seed(ctx context.Context, seed model.Seed) (model.DeviceMetrics, error) {
	return request[model.DeviceMetrics](ctx, c, http.MethodPost, "/internal/seed", nil, seed)
}

func (c *Client) SimulatorID(ctx context.Context) (string, error) {
	var empty struct {
		Simulator string `json:"simulator"`
	}
	reply, err := request[struct {
		Simulator string `json:"simulator"`
	}](ctx, c, http.MethodGet, "/healthz", nil, nil)
	if err != nil {
		return empty.Simulator, err
	}
	if err := model.Name(reply.Simulator, "simulator id"); err != nil {
		return "", model.Fail("protocol", "health endpoint omitted the simulator identity")
	}
	return reply.Simulator, nil
}
