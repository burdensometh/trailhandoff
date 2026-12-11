package api

import (
	"context"
	"log/slog"
	"net/http"

	"trailhandoff/internal/device"
	"trailhandoff/internal/model"
)

type Authorizer interface {
	Authorize(context.Context, model.Authorize) (model.Grant, error)
}

type DeviceServer struct {
	Store     *device.Store
	Authority Authorizer
	Log       *slog.Logger
	Key       string
}

// SealRequest names the confirmed order through which the hot journal prefix
// is handed off to a sealed segment.
type SealRequest struct {
	Device  string `json:"device"`
	Through int64  `json:"through"`
}

func (r SealRequest) Validate() error {
	if err := model.Name(r.Device, "device"); err != nil {
		return err
	}
	if r.Through < 1 || r.Through > model.MaxSequence {
		return model.Fail("invalid", "through must be a positive supported sample sequence")
	}
	return nil
}

func (s DeviceServer) Routes() http.Handler {
	mux := http.NewServeMux()
	h := handler{log: s.Log, key: s.Key}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		write(w, http.StatusOK, map[string]string{"status": "ready", "simulator": s.Store.ID()})
	})
	mux.HandleFunc("POST /internal/seed", h.internal(handleRequest(h, s.seed)))
	mux.HandleFunc("POST /internal/apply", h.internal(handleRequest(h, s.apply)))
	mux.HandleFunc("POST /internal/seal", h.internal(handleRequest(h, s.seal)))
	mux.HandleFunc("GET /v1/journals/{device}/receipts/{id}", handleValue(h, s.receipt))
	mux.HandleFunc("GET /v1/journals/{device}/receipts", handleValue(h, s.receipts))
	mux.HandleFunc("GET /v1/journals/{device}/metrics", handleValue(h, s.metrics))
	mux.HandleFunc("GET /v1/journals/{device}/inventory", handleValue(h, s.inventory))
	if s.Store.Gates.Enabled() {
		mux.HandleFunc("POST /internal/holds", h.internal(handleRequest(h, s.hold)))
		mux.HandleFunc("DELETE /internal/holds", h.internal(handleRequest(h, s.release)))
		mux.HandleFunc("GET /internal/holds", h.internal(handleValue(h, s.holds)))
	}
	return mux
}

func (s DeviceServer) seed(_ *http.Request, in model.Seed) (model.DeviceMetrics, error) {
	return s.Store.Seed(in)
}

func (s DeviceServer) seal(_ *http.Request, in SealRequest) (device.SealReport, error) {
	if err := in.Validate(); err != nil {
		return device.SealReport{}, err
	}
	return s.Store.Seal(in.Device, in.Through)
}

func (s DeviceServer) apply(r *http.Request, in model.Grant) (model.Receipt, error) {
	if err := in.Validate(); err != nil {
		return model.Receipt{}, err
	}
	grant, err := s.Authority.Authorize(r.Context(), model.Authorize{
		CommandID: in.CommandID, Token: in.Token, Simulator: s.Store.ID(),
	})
	if err != nil {
		return model.Receipt{}, err
	}
	if grant.Fingerprint() != in.Fingerprint() {
		return model.Receipt{}, model.Fail("proof_mismatch", "submitted grant differs from the coordinator authorization")
	}
	return s.Store.Apply(r.Context(), grant)
}

func (s DeviceServer) receipt(r *http.Request) (model.Receipt, error) {
	return s.Store.Receipt(r.PathValue("device"), r.PathValue("id"))
}

func (s DeviceServer) receipts(r *http.Request) (model.Page[model.Receipt], error) {
	limit, err := model.PageSize(r.URL.Query().Get("limit"), 20)
	if err != nil {
		return model.Page[model.Receipt]{}, err
	}
	from, err := queryNumber(r, "from", 1, 1, model.MaxSequence)
	if err != nil {
		return model.Page[model.Receipt]{}, err
	}
	to, err := queryNumber(r, "through", model.MaxSequence, from, model.MaxSequence)
	if err != nil {
		return model.Page[model.Receipt]{}, err
	}
	return s.Store.Receipts(r.PathValue("device"), from, to, limit)
}

func (s DeviceServer) metrics(r *http.Request) (model.DeviceMetrics, error) {
	return s.Store.Metrics(r.PathValue("device"))
}

func (s DeviceServer) inventory(r *http.Request) (model.Inventory, error) {
	limit, err := model.PageSize(r.URL.Query().Get("limit"), 50)
	if err != nil {
		return model.Inventory{}, err
	}
	return s.Store.Inventory(r.PathValue("device"), r.URL.Query().Get("cursor"), limit)
}

func (s DeviceServer) hold(_ *http.Request, in device.Hold) ([]device.HoldState, error) {
	err := s.Store.Gates.Set(in)
	return s.Store.Gates.Active(), err
}

func (s DeviceServer) release(_ *http.Request, in device.Hold) ([]device.HoldState, error) {
	s.Store.Gates.Release(in)
	return s.Store.Gates.Active(), nil
}

func (s DeviceServer) holds(_ *http.Request) ([]device.HoldState, error) {
	return s.Store.Gates.Active(), nil
}
