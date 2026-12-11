package api

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"

	"trailhandoff/internal/model"
)

func (s Coordinator) registerGroup(r *http.Request, in model.GroupInput) (model.DispatchGroup, error) {
	return s.Store.RegisterGroup(r.Context(), in)
}

func (s Coordinator) groups(r *http.Request) (model.Page[model.DispatchGroup], error) {
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), 50)
	if err != nil {
		return model.Page[model.DispatchGroup]{}, err
	}
	return s.Store.Groups(r.Context(), q.Get("cursor"), limit)
}

func (s Coordinator) group(r *http.Request) (model.DispatchGroup, error) {
	return s.Store.Group(r.Context(), r.PathValue("group"))
}

func (s Coordinator) groupHandovers(r *http.Request) (model.Page[model.Handover], error) {
	after, limit, err := bounds(r, "after")
	if err != nil {
		return model.Page[model.Handover]{}, err
	}
	return s.Store.Handovers(r.Context(), r.PathValue("group"), after, limit)
}

func (s Coordinator) handover(r *http.Request, in model.HandoverInput) (model.HandoverResult, error) {
	return s.Store.Handover(r.Context(), r.PathValue("group"), in)
}

// handoverPath is the lenient path-parameter entry point: the group comes
// from the URL and the body may use canonical or alias field names.
func (s Coordinator) handoverPath(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	wire, err := readLenient[handoverWire](w, r)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	_, in := wire.input()
	groupID := r.PathValue("group")
	value, err := s.Store.Handover(r.Context(), groupID, in)
	h.result(w, r, value, err)
}

// groupWire accepts both the canonical field names and the common aliases
// used by duty-group / crew / channel callers. Unknown fields are tolerated
// here because this is the compatibility entry point for handover clients.
type groupWire struct {
	ID           string `json:"id"`
	Group        string `json:"group"`
	GroupID      string `json:"group_id"`
	Crew         string `json:"crew"`
	Channel      string `json:"channel"`
	Issuer       string `json:"issuer"`
	ActiveIssuer string `json:"active_issuer"`
	Operator     string `json:"operator"`
}

func (w groupWire) input() model.GroupInput {
	return model.GroupInput{
		ID:       firstNonEmpty(w.ID, w.Group, w.GroupID, w.Crew, w.Channel),
		Issuer:   firstNonEmpty(w.Issuer, w.ActiveIssuer),
		Operator: w.Operator,
	}
}

type handoverWire struct {
	Group               string `json:"group"`
	GroupID             string `json:"group_id"`
	Crew                string `json:"crew"`
	CrewID              string `json:"crew_id"`
	Channel             string `json:"channel"`
	Operator            string `json:"operator"`
	From                string `json:"from"`
	FromIssuer          string `json:"from_issuer"`
	FromSeat            string `json:"from_seat"`
	To                  string `json:"to"`
	ToIssuer            string `json:"to_issuer"`
	ToSeat              string `json:"to_seat"`
	Reason              string `json:"reason"`
	IdempotencyKey      string `json:"idempotency_key"`
	IdempotencyKeyCamel string `json:"idempotencyKey"`
}

func (w handoverWire) input() (string, model.HandoverInput) {
	group := firstNonEmpty(w.Group, w.GroupID, w.Crew, w.CrewID, w.Channel)
	in := model.HandoverInput{
		Operator:       w.Operator,
		From:           firstNonEmpty(w.From, w.FromIssuer, w.FromSeat),
		To:             firstNonEmpty(w.To, w.ToIssuer, w.ToSeat),
		Reason:         w.Reason,
		IdempotencyKey: firstNonEmpty(w.IdempotencyKey, w.IdempotencyKeyCamel),
	}
	return group, in
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func readLenient[T any](w http.ResponseWriter, r *http.Request) (T, error) {
	var value T
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return value, model.Fail("invalid", "request body must be application/json")
	}
	reader := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequest))
	if err := reader.Decode(&value); err != nil {
		return value, model.Fail("invalid", "invalid JSON request: "+err.Error())
	}
	if err := reader.Decode(new(any)); !errors.Is(err, io.EOF) {
		return value, model.Fail("invalid", "request may contain only one JSON object")
	}
	return value, nil
}

func (s Coordinator) registerGroupAny(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	in, err := readLenient[groupWire](w, r)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	value, err := s.Store.RegisterGroup(r.Context(), in.input())
	h.result(w, r, value, err)
}

func (s Coordinator) handoverAny(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	wire, err := readLenient[handoverWire](w, r)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	groupID, in := wire.input()
	value, err := s.Store.Handover(r.Context(), groupID, in)
	h.result(w, r, value, err)
}
