package api

import (
	"context"
	"net/http"

	"trailhandoff/internal/model"
)

func (s Coordinator) readiness(r *http.Request) (model.TransferPage, error) {
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), 50)
	if err != nil {
		return model.TransferPage{}, err
	}
	return s.Store.Readiness(r.Context(), r.PathValue("lane"), q.Get("cursor"), limit)
}

func (c *Client) Readiness(ctx context.Context, lane, cursor string, limit int) (model.TransferPage, error) {
	return request[model.TransferPage](ctx, c, "GET", "/v1/lanes/"+lane+"/readiness", pageQuery(cursor, limit), nil)
}
