package api

import (
	"net/http"

	"trailhandoff/internal/model"
)

// detailFromRequest builds a budget-bounded detail page from the shared query
// conventions: cursor + limit, with plain after/offset as cursor alternatives.
func detailFromRequest(r *http.Request, receipt model.Receipt, scope, path string) (model.Detail, error) {
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), model.DetailDefaultLimit)
	if err != nil {
		return model.Detail{}, err
	}
	cursor := q.Get("cursor")
	if cursor == "" {
		if raw := q.Get("after"); raw != "" {
			after, err := model.ParseDetailOffset(raw)
			if err != nil {
				return model.Detail{}, err
			}
			cursor, err = model.DetailCursorAfter(scope, after)
			if err != nil {
				return model.Detail{}, err
			}
		} else if raw := q.Get("offset"); raw != "" {
			after, err := model.ParseDetailOffset(raw)
			if err != nil {
				return model.Detail{}, err
			}
			cursor, err = model.DetailCursorAfter(scope, after)
			if err != nil {
				return model.Detail{}, err
			}
		}
	}
	page, err := model.DetailPage(receipt, scope, cursor, limit, model.ReportBudget)
	if err != nil {
		return model.Detail{}, err
	}
	page.Path = path
	return page, nil
}

// --- Coordinator terminal detail resource ---------------------------------

func (s Coordinator) commandDetails(r *http.Request) (model.Detail, error) {
	id := r.PathValue("id")
	if err := model.Hex(id, 32, "command id"); err != nil {
		return model.Detail{}, err
	}
	command, err := s.Store.Command(r.Context(), id)
	if err != nil {
		return model.Detail{}, err
	}
	if command.Receipt == nil {
		return model.Detail{}, model.Fail("conflict", "command has no terminal receipt yet")
	}
	return detailFromRequest(r, *command.Receipt, model.CommandDetailScope(id),
		"/v1/commands/"+id+"/details")
}

// commandReport is the bounded regular terminal report. Short receipts are
// emitted with the exact legacy JSON envelope; long deletion lists are
// projected to a bounded receipt carrying the first detail page and a stable
// manifest pointer.
func (s Coordinator) commandReport(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	command, err := s.Store.Command(r.Context(), r.PathValue("id"))
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	view := viewCommand(command, true)
	writeBounded(w, h, r, command, view, nil)
}

// submitReport preserves the legacy submit/replay envelope while bounding a
// replayed submission that already carries a long terminal receipt.
func (s Coordinator) submitReport(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	input, err := read[model.Submit](w, r)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	submission, err := s.Store.Submit(r.Context(), input)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	view := SubmissionView{Command: viewCommand(submission.Command, true), Replayed: submission.Replayed}
	writeBounded(w, h, r, submission, view, nil)
}

// commandsReport serves the device command keyset page with a 64 KiB wire
// guarantee. When the full page fits it is byte-identical to the legacy
// response; otherwise long details are externalized and, if the remaining
// metadata page still exceeds the budget, trailing rows are trimmed and the
// continuation cursor is recomputed at the last retained order.
func (s Coordinator) commandsReport(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), 25)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	deviceID := r.PathValue("device")
	status := q.Get("state")
	page, err := s.Store.Commands(r.Context(), deviceID, status, q.Get("cursor"), limit)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	body, err := encodeJSON(page)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	if len(body) <= model.ReportBudget {
		writeJSONBytes(w, body)
		return
	}

	viewPage := model.Page[CommandView]{Rows: make([]CommandView, 0, len(page.Rows)), At: page.At}
	for _, command := range page.Rows {
		viewPage.Rows = append(viewPage.Rows, viewCommand(command, false))
	}
	viewBody, err := encodeJSON(viewPage)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	for len(viewBody) > model.ReportBudget && len(viewPage.Rows) > 1 {
		viewPage.Rows = viewPage.Rows[:len(viewPage.Rows)-1]
		viewPage.Next = ""
		viewBody, err = encodeJSON(viewPage)
		if err != nil {
			h.result(w, r, nil, err)
			return
		}
	}
	if len(viewBody) > model.ReportBudget {
		h.result(w, r, nil, model.Fail("internal", "command page exceeds the 64 KiB response budget"))
		return
	}
	if len(viewPage.Rows) == 0 {
		h.result(w, r, nil, model.Fail("internal", "command page could not be bounded"))
		return
	}
	last := viewPage.Rows[len(viewPage.Rows)-1]
	viewPage.Next = commandPageCursor(deviceID, status, last.Order, page.At)
	viewBody, err = encodeJSON(viewPage)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	if len(viewBody) > model.ReportBudget {
		h.result(w, r, nil, model.Fail("internal", "command page cursor exceeds the 64 KiB response budget"))
		return
	}
	writeJSONBytes(w, viewBody)
}

// --- Simulator journal detail resource -------------------------------------

func (s DeviceServer) receiptDetails(r *http.Request) (model.Detail, error) {
	deviceID := r.PathValue("device")
	commandID := r.PathValue("id")
	if err := model.Name(deviceID, "device"); err != nil {
		return model.Detail{}, err
	}
	receipt, err := s.Store.Receipt(deviceID, commandID)
	if err != nil {
		return model.Detail{}, err
	}
	return detailFromRequest(r, receipt, model.JournalDetailScope(deviceID, commandID),
		"/v1/journals/"+deviceID+"/receipts/"+commandID+"/details")
}

// receiptReport serves one physical receipt. Trusted internal callers
// (executor recovery and coordinator reconciliation) pass full=1 to receive
// the complete sealed receipt; ordinary duty queries get the size-bounded
// projection with the detail pointer.
func (s DeviceServer) receiptReport(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	if wantsFullReceipt(r) {
		handleValue(h, s.receipt)(w, r)
		return
	}
	receipt, err := s.Store.Receipt(r.PathValue("device"), r.PathValue("id"))
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	view := viewJournalReceipt(&receipt, true)
	writeBounded(w, h, r, receipt, view, nil)
}

// receiptsReport serves the bounded physical receipt window. With full=1 it
// returns the legacy Page[Receipt] used by reconciliation; otherwise long
// lists are externalized and an over-budget window is trimmed with a cursor.
func (s DeviceServer) receiptsReport(w http.ResponseWriter, r *http.Request) {
	h := handler{log: s.Log, key: s.Key}
	if wantsFullReceipt(r) {
		handleValue(h, s.receipts)(w, r)
		return
	}
	q := r.URL.Query()
	deviceID := r.PathValue("device")
	limit, err := model.PageSize(q.Get("limit"), 20)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}

	var page model.Page[model.Receipt]
	if cursorRaw := q.Get("cursor"); cursorRaw != "" {
		cursor, err := model.DecodeCursor(cursorRaw, "journal-receipts/"+deviceID)
		if err != nil {
			h.result(w, r, nil, err)
			return
		}
		page, err = s.Store.Receipts(deviceID, cursor.After+1, model.MaxSequence, limit)
	} else {
		from, err := queryNumber(r, "from", 1, 1, model.MaxSequence)
		if err != nil {
			h.result(w, r, nil, err)
			return
		}
		through, err := queryNumber(r, "through", model.MaxSequence, from, model.MaxSequence)
		if err != nil {
			h.result(w, r, nil, err)
			return
		}
		page, err = s.Store.Receipts(deviceID, from, through, limit)
	}
	if err != nil {
		h.result(w, r, nil, err)
		return
	}

	body, err := encodeJSON(page)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	if len(body) <= model.ReportBudget {
		writeJSONBytes(w, body)
		return
	}

	viewPage := model.Page[ReceiptView]{Rows: make([]ReceiptView, 0, len(page.Rows)), At: page.At}
	for i := range page.Rows {
		viewPage.Rows = append(viewPage.Rows, viewJournalReceipt(&page.Rows[i], false))
	}
	viewBody, err := encodeJSON(viewPage)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	for len(viewBody) > model.ReportBudget && len(viewPage.Rows) > 1 {
		viewPage.Rows = viewPage.Rows[:len(viewPage.Rows)-1]
		viewPage.Next = ""
		viewBody, err = encodeJSON(viewPage)
		if err != nil {
			h.result(w, r, nil, err)
			return
		}
	}
	if len(viewPage.Rows) == 0 || len(viewBody) > model.ReportBudget {
		h.result(w, r, nil, model.Fail("internal", "receipt window could not be bounded"))
		return
	}
	lastOrder := viewPage.Rows[len(viewPage.Rows)-1].Order
	viewPage.Next = journalReceiptPageCursor(deviceID, lastOrder)
	viewBody, err = encodeJSON(viewPage)
	if err != nil {
		h.result(w, r, nil, err)
		return
	}
	if len(viewBody) > model.ReportBudget {
		h.result(w, r, nil, model.Fail("internal", "receipt page cursor exceeds the 64 KiB response budget"))
		return
	}
	writeJSONBytes(w, viewBody)
}

func wantsFullReceipt(r *http.Request) bool {
	switch r.URL.Query().Get("full") {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}
