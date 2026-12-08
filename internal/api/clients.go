package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"trailhandoff/internal/model"
)

type Client struct {
	origin *url.URL
	http   *http.Client
	key    string
}

func NewClient(origin, key string, timeout time.Duration) (*Client, error) {
	endpoint, err := model.Endpoint(origin)
	if err != nil {
		return nil, err
	}
	return &Client{origin: endpoint, key: key, http: &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func request[Out any](ctx context.Context, c *Client, method, path string, query url.Values, value any) (Out, error) {
	var result Out
	var input io.Reader
	if value != nil {
		data, err := json.Marshal(value)
		if err != nil {
			return result, err
		}
		input = bytes.NewReader(data)
	}
	endpoint := *c.origin
	endpoint.Path = path
	endpoint.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), input)
	if err != nil {
		return result, err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.key != "" {
		req.Header.Set(keyHeader, c.key)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var problem model.Problem
		if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&problem); err != nil || problem.Code == "" {
			return result, fmt.Errorf("%s %s returned HTTP %d", method, path, resp.StatusCode)
		}
		return result, &problem
	}
	reader := json.NewDecoder(io.LimitReader(resp.Body, maxResponse))
	if err := reader.Decode(&result); err != nil {
		return result, fmt.Errorf("decode %s: %w", path, err)
	}
	if err := reader.Decode(new(any)); !errors.Is(err, io.EOF) {
		return result, fmt.Errorf("%s returned trailing data", path)
	}
	return result, nil
}

func (c *Client) Claim(ctx context.Context, id string, in model.Claim) (model.ClaimResult, error) {
	return request[model.ClaimResult](ctx, c, "POST", "/internal/claim/"+id, nil, in)
}

func (c *Client) Confirm(ctx context.Context, id string, in model.Report) (model.Command, error) {
	return request[model.Command](ctx, c, "POST", "/internal/confirm/"+id, nil, in)
}

func (c *Client) Authorize(ctx context.Context, in model.Authorize) (model.Grant, error) {
	return request[model.Grant](ctx, c, "POST", "/internal/authorize", nil, in)
}

func (c *Client) Receipt(ctx context.Context, device, command string) (model.Receipt, error) {
	return request[model.Receipt](ctx, c, "GET", "/v1/journals/"+device+"/receipts/"+command, nil, nil)
}

func (c *Client) Receipts(ctx context.Context, device string, start, end int64, limit int) (model.Page[model.Receipt], error) {
	query := make(url.Values)
	query.Set("from", strconv.FormatInt(start, 10))
	query.Set("through", strconv.FormatInt(end, 10))
	query.Set("limit", strconv.Itoa(limit))
	return request[model.Page[model.Receipt]](ctx, c, "GET", "/v1/journals/"+device+"/receipts", query, nil)
}

func (c *Client) Metrics(ctx context.Context, device string) (model.DeviceMetrics, error) {
	return request[model.DeviceMetrics](ctx, c, "GET", "/v1/journals/"+device+"/metrics", nil, nil)
}

func (c *Client) Apply(ctx context.Context, grant model.Grant) (model.Receipt, error) {
	return request[model.Receipt](ctx, c, "POST", "/internal/apply", nil, grant)
}

func (c *Client) Lane(ctx context.Context, lane string) (model.Lane, error) {
	return request[model.Lane](ctx, c, "GET", "/v1/lanes/"+lane, nil, nil)
}

func (c *Client) Summary(ctx context.Context, lane string) (model.LaneSummary, error) {
	return request[model.LaneSummary](ctx, c, "GET", "/v1/lanes/"+lane+"/summary", nil, nil)
}

func (c *Client) Move(ctx context.Context, change model.Cutover) ([]model.Movement, error) {
	return request[[]model.Movement](ctx, c, "POST", "/v1/cutovers", nil, change)
}

func (c *Client) BindApproval(ctx context.Context, draft model.ApprovalDraft) (model.Approval, error) {
	return request[model.Approval](ctx, c, "POST", "/v1/approvals", nil, draft)
}

func (c *Client) Approval(ctx context.Context, id string) (model.Approval, error) {
	return request[model.Approval](ctx, c, "GET", "/v1/approvals/"+id, nil, nil)
}

func (c *Client) ApprovalDevices(ctx context.Context, id, cursor string, limit int) (model.ApprovalPage, error) {
	return request[model.ApprovalPage](ctx, c, "GET", "/v1/approvals/"+id+"/devices", pageQuery(cursor, limit), nil)
}

func (c *Client) CheckApproval(ctx context.Context, id string) (model.ManifestCheck, error) {
	return request[model.ManifestCheck](ctx, c, "GET", "/v1/approvals/"+id+"/check", nil, nil)
}

func (c *Client) SubmitApproval(ctx context.Context, id string) (model.SubmittedCutover, error) {
	return request[model.SubmittedCutover](ctx, c, "POST", "/v1/approvals/"+id+"/submit", nil, struct{}{})
}

func (c *Client) AbandonApproval(ctx context.Context, id string) (model.Approval, error) {
	return request[model.Approval](ctx, c, "POST", "/v1/approvals/"+id+"/abandon", nil, struct{}{})
}

func (c *Client) Submit(ctx context.Context, in model.Submit) (model.Submission, error) {
	return request[model.Submission](ctx, c, "POST", "/v1/commands", nil, in)
}

func (c *Client) Command(ctx context.Context, id string) (model.Command, error) {
	return request[model.Command](ctx, c, "GET", "/v1/commands/"+id, nil, nil)
}

func (c *Client) Revoke(ctx context.Context, id string, in model.Revoke) (model.Command, error) {
	return request[model.Command](ctx, c, "POST", "/v1/commands/"+id+"/revoke", nil, in)
}

func pageQuery(cursor string, limit int) url.Values {
	query := make(url.Values)
	query.Set("cursor", cursor)
	query.Set("limit", strconv.Itoa(limit))
	return query
}

func (c *Client) Devices(ctx context.Context, lane, cursor string, limit int) (model.Page[model.Device], error) {
	query := pageQuery(cursor, limit)
	query.Set("lane", lane)
	return request[model.Page[model.Device]](ctx, c, "GET", "/v1/devices", query, nil)
}

func (c *Client) Commands(ctx context.Context, device, state, cursor string, limit int) (model.Page[model.Command], error) {
	query := pageQuery(cursor, limit)
	query.Set("state", state)
	return request[model.Page[model.Command]](ctx, c, "GET", "/v1/devices/"+device+"/commands", query, nil)
}

func (c *Client) Audit(ctx context.Context, device, cursor string, limit int) (model.DeviceAudit, error) {
	return request[model.DeviceAudit](ctx, c, "GET", "/v1/devices/"+device+"/audit", pageQuery(cursor, limit), nil)
}

func (c *Client) Inventory(ctx context.Context, device, cursor string, limit int) (model.Inventory, error) {
	return request[model.Inventory](ctx, c, "GET", "/v1/journals/"+device+"/inventory", pageQuery(cursor, limit), nil)
}

func (c *Client) History(ctx context.Context, id string, after int64, limit int) (model.Page[model.History], error) {
	q := url.Values{"after": {strconv.FormatInt(after, 10)}, "limit": {strconv.Itoa(limit)}}
	return request[model.Page[model.History]](ctx, c, "GET", "/v1/commands/"+id+"/history", q, nil)
}

func (c *Client) Movements(ctx context.Context, lane string, after int64, limit int) (model.Page[model.Movement], error) {
	q := url.Values{"after": {strconv.FormatInt(after, 10)}, "limit": {strconv.Itoa(limit)}}
	return request[model.Page[model.Movement]](ctx, c, "GET", "/v1/lanes/"+lane+"/movements", q, nil)
}
