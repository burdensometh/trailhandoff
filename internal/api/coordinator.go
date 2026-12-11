package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"trailhandoff/internal/ledger"
	"trailhandoff/internal/model"
	"trailhandoff/internal/transport"
)

type Coordinator struct {
	Store   *ledger.Store
	Devices map[string]*Client
	Pump    *transport.Pump
	Log     *slog.Logger
	Key     string
}

func (s Coordinator) Routes() http.Handler {
	mux := http.NewServeMux()
	h := handler{log: s.Log, key: s.Key}
	mux.HandleFunc("GET /healthz", handleValue(h, s.health))
	mux.HandleFunc("GET /v1/status", handleValue(h, s.status))

	mux.HandleFunc("POST /v1/lanes", handleRequest(h, s.registerLane))
	mux.HandleFunc("GET /v1/lanes", handleValue(h, s.lanes))
	mux.HandleFunc("GET /v1/lanes/{lane}", handleValue(h, s.lane))
	mux.HandleFunc("GET /v1/lanes/{lane}/summary", handleValue(h, s.summary))
	mux.HandleFunc("GET /v1/lanes/{lane}/readiness", handleValue(h, s.readiness))
	mux.HandleFunc("GET /v1/lanes/{lane}/movements", handleValue(h, s.movements))
	mux.HandleFunc("POST /v1/cutovers", handleRequest(h, s.move))

	// Dispatch-group authority handovers. The same resource is exposed under
	// the groups / dispatch-groups / crews nouns so duty-group clients using
	// either vocabulary reach the same persisted boundary.
	for _, prefix := range []string{"/v1/groups", "/v1/dispatch-groups", "/v1/crews"} {
		mux.HandleFunc("POST "+prefix, s.registerGroupAny)
		mux.HandleFunc("GET "+prefix, handleValue(h, s.groups))
		mux.HandleFunc("GET "+prefix+"/{group}", handleValue(h, s.group))
		mux.HandleFunc("GET "+prefix+"/{group}/handovers", handleValue(h, s.groupHandovers))
		mux.HandleFunc("POST "+prefix+"/{group}/handovers", s.handoverPath)
		mux.HandleFunc("POST "+prefix+"/{group}/handover", s.handoverPath)
		mux.HandleFunc("POST "+prefix+"/{group}/authority", s.handoverPath)
	}
	mux.HandleFunc("POST /v1/handovers", s.handoverAny)
	mux.HandleFunc("POST /v1/handover", s.handoverAny)

	mux.HandleFunc("POST /v1/devices", handleRequest(h, s.registerDevice))
	mux.HandleFunc("GET /v1/devices", handleValue(h, s.devices))
	mux.HandleFunc("GET /v1/devices/{device}", handleValue(h, s.getDevice))
	mux.HandleFunc("GET /v1/devices/{device}/commands", handleValue(h, s.commands))
	mux.HandleFunc("GET /v1/devices/{device}/audit", handleValue(h, s.audit))

	mux.HandleFunc("POST /v1/commands", handleRequest(h, s.submit))
	mux.HandleFunc("GET /v1/commands/{id}", handleValue(h, s.command))
	mux.HandleFunc("GET /v1/commands/{id}/history", handleValue(h, s.history))
	mux.HandleFunc("POST /v1/commands/{id}/revoke", handleRequest(h, s.revoke))

	mux.HandleFunc("POST /internal/claim/{id}", h.internal(handleRequest(h, s.claim)))
	mux.HandleFunc("POST /internal/confirm/{id}", h.internal(handleRequest(h, s.confirm)))
	mux.HandleFunc("POST /internal/authorize", h.internal(handleRequest(h, s.authorize)))
	return mux
}

func (s Coordinator) health(r *http.Request) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.Store.Ready(ctx); err != nil {
		return nil, model.Fail("service_unavailable", "database unavailable")
	}
	return map[string]string{"status": "ready"}, nil
}

type fleetStatus struct {
	Ledger ledger.FleetState `json:"ledger"`
	Pump   model.PumpStats   `json:"pump"`
}

func (s Coordinator) status(r *http.Request) (fleetStatus, error) {
	data, err := s.Store.State(r.Context())
	return fleetStatus{Ledger: data, Pump: s.Pump.Stats()}, err
}

func (s Coordinator) registerLane(r *http.Request, in model.LaneInput) (model.Lane, error) {
	return s.Store.RegisterLane(r.Context(), in)
}

func (s Coordinator) lanes(r *http.Request) (model.Page[model.Lane], error) {
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), 50)
	if err != nil {
		return model.Page[model.Lane]{}, err
	}
	return s.Store.Lanes(r.Context(), q.Get("cursor"), limit)
}

func (s Coordinator) lane(r *http.Request) (model.Lane, error) {
	return s.Store.Lane(r.Context(), r.PathValue("lane"))
}

func (s Coordinator) summary(r *http.Request) (model.LaneSummary, error) {
	return s.Store.Summary(r.Context(), r.PathValue("lane"))
}

func (s Coordinator) movements(r *http.Request) (model.Page[model.Movement], error) {
	after, limit, err := bounds(r, "after")
	if err != nil {
		return model.Page[model.Movement]{}, err
	}
	return s.Store.Movements(r.Context(), r.PathValue("lane"), after, limit)
}

func (s Coordinator) move(r *http.Request, in model.Cutover) ([]model.Movement, error) {
	return s.Store.Move(r.Context(), in)
}

func (s Coordinator) registerDevice(r *http.Request, in model.DeviceInput) (model.Device, error) {
	if err := in.Validate(); err != nil {
		return model.Device{}, err
	}
	client := s.Devices[in.Simulator]
	if client == nil {
		return model.Device{}, model.Fail("invalid", "unknown simulator placement")
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if _, err := client.Metrics(ctx, in.ID); err != nil {
		switch model.Code(err) {
		case "not_found":
			return model.Device{}, model.Fail("conflict", "device simulator must have an initial journal")
		default:
			return model.Device{}, model.Fail("service_unavailable", "device simulator is unavailable")
		}
	}
	return s.Store.RegisterDevice(r.Context(), in)
}

func (s Coordinator) devices(r *http.Request) (model.Page[model.Device], error) {
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), 50)
	if err != nil {
		return model.Page[model.Device]{}, err
	}
	return s.Store.Devices(r.Context(), q.Get("lane"), q.Get("cursor"), limit)
}

func (s Coordinator) getDevice(r *http.Request) (model.Device, error) {
	return s.Store.Device(r.Context(), r.PathValue("device"))
}

func (s Coordinator) commands(r *http.Request) (model.Page[model.Command], error) {
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), 25)
	if err != nil {
		return model.Page[model.Command]{}, err
	}
	return s.Store.Commands(r.Context(), r.PathValue("device"), q.Get("state"), q.Get("cursor"), limit)
}

func (s Coordinator) submit(r *http.Request, in model.Submit) (model.Submission, error) {
	return s.Store.Submit(r.Context(), in)
}

func (s Coordinator) command(r *http.Request) (model.Command, error) {
	return s.Store.Command(r.Context(), r.PathValue("id"))
}

func (s Coordinator) revoke(r *http.Request, in model.Revoke) (model.Command, error) {
	return s.Store.Revoke(r.Context(), r.PathValue("id"), in)
}

func (s Coordinator) history(r *http.Request) (model.Page[model.History], error) {
	after, limit, err := bounds(r, "after")
	if err != nil {
		return model.Page[model.History]{}, err
	}
	return s.Store.History(r.Context(), r.PathValue("id"), after, limit)
}

func (s Coordinator) claim(r *http.Request, in model.Claim) (model.ClaimResult, error) {
	return s.Store.Claim(r.Context(), r.PathValue("id"), in)
}

func (s Coordinator) confirm(r *http.Request, in model.Report) (model.Command, error) {
	if err := model.Hex(r.PathValue("id"), 32, "command id"); err != nil {
		return model.Command{}, err
	}
	return s.Store.Confirm(r.Context(), r.PathValue("id"), in)
}

func (s Coordinator) authorize(r *http.Request, in model.Authorize) (model.Grant, error) {
	return s.Store.Authorize(r.Context(), in)
}
