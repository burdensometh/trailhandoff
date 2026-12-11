package api

import (
	"context"

	"trailhandoff/internal/model"
)

// Canonical frozen audit-batch client surface.

// CreateAuditBatch opens a frozen reconciliation batch for a device through
// the nested device route.
func (c *Client) CreateAuditBatch(ctx context.Context, device string, in model.AuditBatchCreate) (model.AuditBatch, error) {
	return request[model.AuditBatch](ctx, c, "POST",
		"/v1/devices/"+device+"/audit-batches", nil, in)
}

// CreateAuditBatchTop opens a batch through the top-level resource route; the
// device is carried in the request body.
func (c *Client) CreateAuditBatchTop(ctx context.Context, in model.AuditBatchCreate) (model.AuditBatch, error) {
	return request[model.AuditBatch](ctx, c, "POST", "/v1/audit-batches", nil, in)
}

// AuditBatch fetches one batch manifest with its fixed segments.
func (c *Client) AuditBatch(ctx context.Context, id string) (model.AuditBatch, error) {
	return request[model.AuditBatch](ctx, c, "GET", "/v1/audit-batches/"+id, nil, nil)
}

// AuditBatches pages batch manifests, optionally restricted to one device.
func (c *Client) AuditBatches(ctx context.Context, device, cursor string, limit int) (model.Page[model.AuditBatch], error) {
	query := pageQuery(cursor, limit)
	if device != "" {
		query.Set("device", device)
	}
	return request[model.Page[model.AuditBatch]](ctx, c, "GET", "/v1/audit-batches", query, nil)
}

// AuditBatchPages reads one frozen continuation page.
func (c *Client) AuditBatchPages(ctx context.Context, id, cursor string, limit int) (model.AuditBatchPage, error) {
	return request[model.AuditBatchPage](ctx, c, "GET",
		"/v1/audit-batches/"+id+"/pages", pageQuery(cursor, limit), nil)
}

// RecheckAuditBatch records a recovery pass over the batch's originally
// unavailable segments without mutating the frozen batch.
func (c *Client) RecheckAuditBatch(ctx context.Context, id string) (model.AuditRecheckRound, error) {
	return request[model.AuditRecheckRound](ctx, c, "POST",
		"/v1/audit-batches/"+id+"/recheck", nil, struct{}{})
}

// AuditRechecks lists the immutable recovery rounds of a batch.
func (c *Client) AuditRechecks(ctx context.Context, id string) (model.Page[model.AuditRecheckRound], error) {
	return request[model.Page[model.AuditRecheckRound]](ctx, c, "GET",
		"/v1/audit-batches/"+id+"/rechecks", nil, nil)
}

// AuditRecheck loads one recovery round by round id or one-based number.
func (c *Client) AuditRecheck(ctx context.Context, batchID, reference string) (model.AuditRecheckRound, error) {
	return request[model.AuditRecheckRound](ctx, c, "GET",
		"/v1/audit-batches/"+batchID+"/rechecks/"+reference, nil, nil)
}

// ---------- naming aliases for the same contract ----------

// FreezeAuditBatch is the action-oriented alias of CreateAuditBatch.
func (c *Client) FreezeAuditBatch(ctx context.Context, device string, in model.AuditBatchCreate) (model.AuditBatch, error) {
	return c.CreateAuditBatch(ctx, device, in)
}

// StartAuditBatch is an alias of CreateAuditBatch.
func (c *Client) StartAuditBatch(ctx context.Context, device string, in model.AuditBatchCreate) (model.AuditBatch, error) {
	return c.CreateAuditBatch(ctx, device, in)
}

// BindAuditBatch is the manifest-binding style alias of CreateAuditBatch.
func (c *Client) BindAuditBatch(ctx context.Context, device string, in model.AuditBatchCreate) (model.AuditBatch, error) {
	return c.CreateAuditBatch(ctx, device, in)
}

// CreateAuditSession reaches the same frozen batch through the audit-session
// route family.
func (c *Client) CreateAuditSession(ctx context.Context, device string, in model.AuditBatchCreate) (model.AuditBatch, error) {
	return request[model.AuditBatch](ctx, c, "POST",
		"/v1/devices/"+device+"/audit-sessions", nil, in)
}

// CreateReconciliation reaches the same frozen batch through the
// reconciliation route family.
func (c *Client) CreateReconciliation(ctx context.Context, device string, in model.AuditBatchCreate) (model.AuditBatch, error) {
	return request[model.AuditBatch](ctx, c, "POST",
		"/v1/devices/"+device+"/reconciliations", nil, in)
}

// GetAuditBatch is an alias of AuditBatch.
func (c *Client) GetAuditBatch(ctx context.Context, id string) (model.AuditBatch, error) {
	return c.AuditBatch(ctx, id)
}

// AuditBatchPage is the singular alias of AuditBatchPages.
func (c *Client) AuditBatchPage(ctx context.Context, id, cursor string, limit int) (model.AuditBatchPage, error) {
	return c.AuditBatchPages(ctx, id, cursor, limit)
}

// AuditBatchRecheck is the action-style alias of RecheckAuditBatch.
func (c *Client) AuditBatchRecheck(ctx context.Context, id string) (model.AuditRecheckRound, error) {
	return c.RecheckAuditBatch(ctx, id)
}

// RecheckAudit is a short alias of RecheckAuditBatch.
func (c *Client) RecheckAudit(ctx context.Context, id string) (model.AuditRecheckRound, error) {
	return c.RecheckAuditBatch(ctx, id)
}

// AuditBatchCursor is a small helper for callers that want an explicit page
// query with the default page size.
func AuditBatchCursor(cursor string, limit int) string {
	values := pageQuery(cursor, limit)
	return values.Encode()
}
