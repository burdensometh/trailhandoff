package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"

	"trailhandoff/internal/model"
)

// ReceiptView is the regular-report projection of a sealed Receipt. It keeps
// every proof field with the same JSON names as model.Receipt. When the
// ordered removal list is too long for the 64 KiB report budget the list is
// externalized: Removed becomes an empty marker and Details carries the
// verifiable manifest plus the first bounded detail page.
type ReceiptView struct {
	DeviceID     string        `json:"device"`
	CommandID    string        `json:"command"`
	Order        int64         `json:"order"`
	Outcome      string        `json:"outcome"`
	Removed      []string      `json:"removed"`
	GrantDigest  string        `json:"grant_digest"`
	EffectDigest string        `json:"effect_digest"`
	RecordedAt   time.Time     `json:"recorded_at"`
	Details      *model.Detail `json:"details,omitempty"`
}

// CommandView mirrors model.Command for bounded regular reports.
type CommandView struct {
	ID        string              `json:"id"`
	DeviceID  string              `json:"device"`
	LaneID    string              `json:"lane"`
	Issuer    string              `json:"issuer"`
	Key       string              `json:"key"`
	Selector  model.Selector      `json:"selector"`
	Order     int64               `json:"order"`
	Status    string              `json:"status"`
	Grant     *model.GrantSummary `json:"grant,omitempty"`
	Receipt   *ReceiptView        `json:"receipt,omitempty"`
	CreatedAt time.Time           `json:"created_at"`
	UpdatedAt time.Time           `json:"updated_at"`

	// Details is the same manifest/page carried by Receipt.Details, exposed at
	// the command envelope for clients that look for the detail pointer there.
	Details *model.Detail `json:"details,omitempty"`
}

// SubmissionView mirrors model.Submission for the submit/replay response.
type SubmissionView struct {
	Command  CommandView `json:"command"`
	Replayed bool        `json:"replayed"`
}

// encodeJSON encodes exactly like handler.write (json.Encoder appends a
// newline) so size measurements match the bytes a client receives.
func encodeJSON(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func writeJSONBytes(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// writeBounded emits full when its encoded form fits the 64 KiB regular-report
// budget; otherwise it emits the pre-projected bounded view. Error mapping is
// identical to the generic handlers.
func writeBounded(w http.ResponseWriter, h handler, r *http.Request, full, view any, err error) {
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	body, err := encodeJSON(full)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	if len(body) <= model.ReportBudget {
		writeJSONBytes(w, body)
		return
	}
	viewBody, err := encodeJSON(view)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	if len(viewBody) > model.ReportBudget {
		h.result(w, r, nil, model.Fail("internal", "bounded report exceeds the 64 KiB response budget"))
		return
	}
	writeJSONBytes(w, viewBody)
}

// receiptKeptInline reports whether a receipt's own JSON is small enough to
// preserve the complete Removed list inside a regular report.
func receiptKeptInline(r *model.Receipt) bool {
	body, err := json.Marshal(r)
	if err != nil {
		return false
	}
	return len(body) <= model.ReportBudget-4096
}

// viewReceipt projects one receipt. When embedPage is true the externalized
// view carries the first budgeted detail page (with its continuation cursor);
// otherwise it carries the manifest header only, for row lists.
func viewReceipt(r *model.Receipt, scope, detailPath string, embedPage bool) *ReceiptView {
	if r == nil {
		return nil
	}
	view := &ReceiptView{
		DeviceID:     r.DeviceID,
		CommandID:    r.CommandID,
		Order:        r.Order,
		Outcome:      r.Outcome,
		Removed:      r.Removed,
		GrantDigest:  r.GrantDigest,
		EffectDigest: r.EffectDigest,
		RecordedAt:   r.RecordedAt,
	}
	if receiptKeptInline(r) {
		return view
	}
	// Long detail: do not embed the list inline; point at the stable resource.
	view.Removed = []string{}
	if embedPage {
		page, err := model.DetailPage(*r, scope, "", model.DetailDefaultLimit, model.ReportBudget)
		if err == nil {
			page.Path = detailPath
			view.Details = &page
			return view
		}
	}
	manifest := model.DetailManifest(*r)
	manifest.Path = detailPath
	manifest.Limit = model.DetailDefaultLimit
	view.Details = &manifest
	return view
}

// viewCommand projects a coordinator command for a bounded report.
func viewCommand(cmd model.Command, embedPage bool) CommandView {
	view := CommandView{
		ID:        cmd.ID,
		DeviceID:  cmd.DeviceID,
		LaneID:    cmd.LaneID,
		Issuer:    cmd.Issuer,
		Key:       cmd.Key,
		Selector:  cmd.Selector,
		Order:     cmd.Order,
		Status:    cmd.Status,
		Grant:     cmd.Grant,
		CreatedAt: cmd.CreatedAt,
		UpdatedAt: cmd.UpdatedAt,
	}
	if cmd.Receipt != nil {
		scope := model.CommandDetailScope(cmd.ID)
		path := "/v1/commands/" + cmd.ID + "/details"
		view.Receipt = viewReceipt(cmd.Receipt, scope, path, embedPage)
		view.Details = view.Receipt.Details
	}
	return view
}

// viewJournalReceipt projects a physical journal receipt for a bounded report.
func viewJournalReceipt(r *model.Receipt, embedPage bool) ReceiptView {
	scope := model.JournalDetailScope(r.DeviceID, r.CommandID)
	path := "/v1/journals/" + r.DeviceID + "/receipts/" + r.CommandID + "/details"
	return *viewReceipt(r, scope, path, embedPage)
}

// commandPageCursor rebuilds a continuation cursor rooted at a retained row.
func commandPageCursor(deviceID, status string, order, at int64) string {
	return model.Cursor{
		Scope: "commands/" + deviceID + "/" + status,
		After: order,
		At:    at,
	}.Encode()
}

// journalReceiptPageCursor rebuilds a continuation cursor for the physical
// receipt window after budget trimming.
func journalReceiptPageCursor(deviceID string, order int64) string {
	return model.Cursor{
		Scope: "journal-receipts/" + deviceID,
		After: order,
	}.Encode()
}
