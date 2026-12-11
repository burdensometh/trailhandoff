package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"sort"
	"time"

	"trailhandoff/internal/ledger"
	"trailhandoff/internal/model"
)

// auditBatchPageLimit reads the page size from the conventional limit query
// parameter, accepting page_size as an alias.
func auditBatchPageLimit(r *http.Request, fallback int) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		raw = r.URL.Query().Get("page_size")
	}
	return model.PageSize(raw, fallback)
}

// decodeAuditBatchCreate decodes the create request tolerantly: the batch
// contract is also reached by witnesses that send a subset or additional
// fields, and path-based creation may carry an empty body.
func decodeAuditBatchCreate(r *http.Request) (model.AuditBatchCreate, error) {
	var in model.AuditBatchCreate
	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		return in, nil
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil || mediaType != "application/json" {
		return in, model.Fail("invalid", "request body must be application/json")
	}
	decoder := json.NewDecoder(io.LimitReader(r.Body, maxRequest))
	if err := decoder.Decode(&in); err != nil && !errors.Is(err, io.EOF) {
		return in, model.Fail("invalid", "invalid JSON request: "+err.Error())
	}
	return in, nil
}

// createAuditBatchHTTP is the HTTP entry point for batch creation.
func (s Coordinator) createAuditBatchHTTP(r *http.Request) (model.AuditBatch, error) {
	in, err := decodeAuditBatchCreate(r)
	if err != nil {
		return model.AuditBatch{}, err
	}
	return s.createAuditBatch(r, in)
}

// auditEvidenceTimeout bounds one segment's evidence fetch. Segment capture is
// sequential but every call is bounded, and a failed terminal is recorded as
// an unavailable segment instead of failing the whole batch.
const auditEvidenceTimeout = 4 * time.Second

// auditCommandChunk sizes the coordinator-record reads used while freezing a
// boundary larger than one SQL page.
const auditCommandChunk = 200

// frozenWindowIssues assembles the deterministic issue list for one continuation
// window over a frozen batch. Commands inside segments that failed evidence
// capture are not adjudicated against absent proof; each intersecting
// unavailable segment contributes one availability marker anchored inside the
// window. All other ranges are compared with the shared engine over the frozen
// coordinator records and frozen physical receipts.
func frozenWindowIssues(start, stop int64, commands []model.Command,
	physical map[int64]model.Receipt, segments []model.AuditSegment) []model.ReconcileIssue {
	blocked := make(map[int64]struct{})
	markers := make([]model.ReconcileIssue, 0, len(segments))
	for _, segment := range segments {
		if segment.Status != model.AuditSegmentUnavailable {
			continue
		}
		if segment.To < start || segment.From > stop {
			continue
		}
		for order := segment.From; order <= segment.To; order++ {
			blocked[order] = struct{}{}
		}
		detail := segment.Detail
		if detail == "" {
			detail = "evidence segment was unavailable when the batch was frozen"
		}
		markers = append(markers, model.ReconcileIssue{
			Order:  max(segment.From, start),
			Kind:   model.AuditEvidenceUnavailable,
			Detail: detail,
		})
	}
	adjudicated := make([]model.Command, 0, len(commands))
	for _, command := range commands {
		if _, ok := blocked[command.Order]; ok {
			continue
		}
		adjudicated = append(adjudicated, command)
	}
	issues := buildAuditIssues(start, stop, adjudicated, physical)
	issues = append(issues, markers...)
	sort.SliceStable(issues, func(i, j int) bool {
		if issues[i].Order != issues[j].Order {
			return issues[i].Order < issues[j].Order
		}
		return issues[i].Kind < issues[j].Kind
	})
	return issues
}

func commandsInRange(commands []model.Command, from, to int64) []model.Command {
	result := make([]model.Command, 0)
	for _, command := range commands {
		if command.Order >= from && command.Order <= to {
			result = append(result, command)
		}
	}
	return result
}

func auditFailureDetail(err error) string {
	detail := model.Code(err) + ": " + err.Error()
	if len(detail) > 240 {
		detail = detail[:240]
	}
	return detail
}

// loadFrozenCommands reads every coordinator command up to through in stable
// order. The returned rows are the coordination records as they exist at the
// freeze instant; they are serialized immutably into the batch.
func (s Coordinator) loadFrozenCommands(ctx context.Context, deviceID string, through int64) ([]model.Command, error) {
	commands := make([]model.Command, 0)
	for from := int64(1); from <= through; {
		to := min(through, from+auditCommandChunk-1)
		rows, err := s.Store.Window(ctx, deviceID, from, to, auditCommandChunk)
		if err != nil {
			return nil, err
		}
		commands = append(commands, rows...)
		from = to + 1
	}
	return commands, nil
}

// freezeAuditBatch pins the device's coordinator records and fetches the
// physical evidence segment by segment. The boundary is fixed at this instant;
// concurrent device progress and later reports never alter the stored batch.
func (s Coordinator) freezeAuditBatch(ctx context.Context, deviceID, operator string,
	requestedThrough int64, pageSize int) (model.AuditBatch, error) {
	device, err := s.Store.Device(ctx, deviceID)
	if err != nil {
		return model.AuditBatch{}, err
	}
	through := requestedThrough
	if through == 0 {
		through = device.Admitted
	}
	if through > device.Admitted {
		return model.AuditBatch{}, model.Fail("invalid",
			fmt.Sprintf("audit boundary through %d exceeds device submission head %d", through, device.Admitted))
	}

	commands, err := s.loadFrozenCommands(ctx, deviceID, through)
	if err != nil {
		return model.AuditBatch{}, err
	}
	client := s.Devices[device.Simulator]

	segments := make([]model.AuditSegment, 0)
	receiptRecords := make([]ledger.AuditBatchReceiptRecord, 0)
	capturedSegments, unavailableSegments, evidenceCount, issueCount := 0, 0, 0, 0

	for index, lo := 1, int64(1); lo <= through; index++ {
		hi := min(through, lo+int64(pageSize)-1)
		segment := model.AuditSegment{
			Index: index, From: lo, To: hi,
			Status: model.AuditSegmentCaptured,
			Issues: []model.ReconcileIssue{},
		}
		segmentCommands := commandsInRange(commands, lo, hi)

		if client == nil {
			segment.Status = model.AuditSegmentUnavailable
			segment.Detail = "device placement " + device.Simulator + " has no configured simulator client"
			segment.Issues = []model.ReconcileIssue{{
				Order: lo, Kind: model.AuditEvidenceUnavailable, Detail: segment.Detail,
			}}
		} else {
			fetchCtx, cancel := context.WithTimeout(ctx, auditEvidenceTimeout)
			report, fetchErr := client.Receipts(fetchCtx, deviceID, lo, hi, int(hi-lo+1))
			cancel()
			if fetchErr != nil {
				segment.Status = model.AuditSegmentUnavailable
				segment.Detail = auditFailureDetail(fetchErr)
				segment.Issues = []model.ReconcileIssue{{
					Order: lo, Kind: model.AuditEvidenceUnavailable, Detail: model.Code(fetchErr),
				}}
			} else {
				segment.ObservedThrough = report.At
				segment.Rows = len(report.Rows)
				physical := make(map[int64]model.Receipt, len(report.Rows))
				segmentReceipts := make([]model.Receipt, 0, len(report.Rows))
				for _, receipt := range report.Rows {
					physical[receipt.Order] = receipt
					segmentReceipts = append(segmentReceipts, receipt)
					receiptRecords = append(receiptRecords, ledger.AuditBatchReceiptRecord{
						SegmentIndex: index, Receipt: receipt,
					})
				}
				raw, _ := json.Marshal(segmentReceipts)
				segment.Digest = model.Digest(raw)
				segment.Issues = buildAuditIssues(lo, hi, segmentCommands, physical)
				evidenceCount += len(report.Rows)
				issueCount += len(segment.Issues)
				capturedSegments++
			}
		}
		if segment.Status == model.AuditSegmentUnavailable {
			unavailableSegments++
			issueCount += len(segment.Issues)
		}
		segments = append(segments, segment)
		lo = hi + 1
	}

	status := model.AuditBatchComplete
	if unavailableSegments > 0 {
		status = model.AuditBatchPartial
	}
	id, err := model.Token()
	if err != nil {
		return model.AuditBatch{}, err
	}
	batch := model.AuditBatch{
		ID:                  id,
		DeviceID:            deviceID,
		Simulator:           device.Simulator,
		Operator:            operator,
		Through:             through,
		Boundary:            through,
		From:                1,
		PageSize:            pageSize,
		Status:              status,
		CommandCount:        len(commands),
		EvidenceCount:       evidenceCount,
		IssueCount:          issueCount,
		SegmentCount:        len(segments),
		CapturedSegments:    capturedSegments,
		UnavailableSegments: unavailableSegments,
		Segments:            segments,
	}
	batch.ManifestDigest = model.AuditManifestDigest(model.AuditManifestContent{
		Device: deviceID, Through: through, PageSize: pageSize,
		Commands: commands, Segments: segments,
	})
	if err := s.Store.SaveAuditBatch(ctx, ledger.AuditBatchSnapshot{
		Batch: batch, Commands: commands, Segments: segments, Receipts: receiptRecords,
	}); err != nil {
		return model.AuditBatch{}, err
	}
	return s.Store.AuditBatch(ctx, id, true)
}

// createAuditBatch handles both the nested device route (device in the path)
// and the top-level resource route (device in the request body).
func (s Coordinator) createAuditBatch(r *http.Request, in model.AuditBatchCreate) (model.AuditBatch, error) {
	deviceID := r.PathValue("device")
	if deviceID == "" {
		deviceID = in.Device
	}
	if pathDevice := r.PathValue("device"); pathDevice != "" && in.Device != "" && in.Device != pathDevice {
		return model.AuditBatch{}, model.Fail("invalid", "device in path and request body disagree")
	}
	in.Device = deviceID
	device, size, err := in.Normalize()
	if err != nil {
		return model.AuditBatch{}, err
	}
	return s.freezeAuditBatch(r.Context(), device, in.Operator, in.Through, size)
}

func (s Coordinator) getAuditBatch(r *http.Request) (model.AuditBatch, error) {
	id := r.PathValue("batch")
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return model.AuditBatch{}, err
	}
	return s.Store.AuditBatch(r.Context(), id, true)
}

func (s Coordinator) listAuditBatches(r *http.Request) (model.Page[model.AuditBatch], error) {
	q := r.URL.Query()
	limit, err := auditBatchPageLimit(r, 50)
	if err != nil {
		return model.Page[model.AuditBatch]{}, err
	}
	deviceID := r.PathValue("device")
	scope := "audit-batches"
	if deviceID != "" {
		scope = model.AuditBatchListScope(deviceID)
	} else {
		deviceID = q.Get("device")
	}
	cursor, err := model.DecodeCursor(q.Get("cursor"), scope)
	if err != nil {
		return model.Page[model.AuditBatch]{}, err
	}
	return s.Store.AuditBatches(r.Context(), deviceID, cursor, limit)
}

// auditBatchPages serves one continuation page entirely from the frozen batch.
func (s Coordinator) auditBatchPages(r *http.Request) (model.AuditBatchPage, error) {
	q := r.URL.Query()
	id := r.PathValue("batch")
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return model.AuditBatchPage{}, err
	}
	limit, err := auditBatchPageLimit(r, model.DefaultAuditPageSize)
	if err != nil {
		return model.AuditBatchPage{}, err
	}
	batch, err := s.Store.AuditBatch(r.Context(), id, false)
	if err != nil {
		return model.AuditBatchPage{}, err
	}
	cursor, err := model.DecodeCursor(q.Get("cursor"), model.AuditBatchCursorScope(id))
	if err != nil {
		return model.AuditBatchPage{}, err
	}
	if q.Get("cursor") == "" {
		cursor.At = batch.Through
	} else if cursor.At != 0 && cursor.At != batch.Through {
		return model.AuditBatchPage{}, model.Fail("invalid", "cursor boundary does not match the frozen audit batch")
	}

	device, err := s.Store.Device(r.Context(), batch.DeviceID)
	if err != nil {
		return model.AuditBatchPage{}, err
	}
	out := model.AuditBatchPage{
		Device:   device,
		BatchID:  id,
		Frozen:   true,
		Through:  batch.Through,
		Issues:   []model.ReconcileIssue{},
		Segments: []model.AuditSegment{},
	}
	start := cursor.After + 1
	out.From = start
	if start > batch.Through {
		return out, nil
	}
	stop := min(batch.Through, start+int64(limit)-1)
	commands, physical, segments, err := s.Store.AuditBatchWindow(r.Context(), id, start, stop)
	if err != nil {
		return model.AuditBatchPage{}, err
	}
	out.Examined = len(commands)
	out.Issues = frozenWindowIssues(start, stop, commands, physical, segments)

	pageSegments := make([]model.AuditSegment, len(segments))
	for i, segment := range segments {
		segment.Issues = nil // page payload reports status/ranges; full frozen issues live on the batch
		pageSegments[i] = segment
	}
	out.Segments = pageSegments
	if len(segments) == 1 && segments[0].From == start && segments[0].To == stop {
		aligned := segments[0]
		aligned.Issues = nil
		out.Segment = &aligned
	}
	if stop < batch.Through {
		cursor.After = stop
		out.Next = cursor.Encode()
	}
	return out, nil
}

// runAuditRecheck retries evidence retrieval only for the segments that were
// unavailable when the batch was frozen. The result is recorded as a new
// immutable round; the original batch and its pages are never modified.
func (s Coordinator) runAuditRecheck(ctx context.Context, id string) (model.AuditRecheckRound, error) {
	batch, err := s.Store.AuditBatch(ctx, id, true)
	if err != nil {
		return model.AuditRecheckRound{}, err
	}
	commands, err := s.Store.AuditBatchCommands(ctx, id)
	if err != nil {
		return model.AuditRecheckRound{}, err
	}
	client := s.Devices[batch.Simulator]

	roundID, err := model.Token()
	if err != nil {
		return model.AuditRecheckRound{}, err
	}
	round := model.AuditRecheckRound{
		ID:       roundID,
		BatchID:  id,
		Status:   model.AuditRecheckComplete,
		Segments: []model.AuditSegmentRecheck{},
		Issues:   []model.ReconcileIssue{},
	}
	reports := make([]model.AuditSegmentRecheck, 0)
	receiptRecords := make([]ledger.AuditBatchReceiptRecord, 0)

	for _, segment := range batch.Segments {
		if segment.Status != model.AuditSegmentUnavailable {
			continue
		}
		report := model.AuditSegmentRecheck{
			Index: segment.Index, From: segment.From, To: segment.To,
			Issues: []model.ReconcileIssue{},
		}
		switch {
		case client == nil:
			report.Status = model.AuditSegmentUnavailable
			report.Recheckable = false
			report.Detail = "device placement " + batch.Simulator + " has no configured simulator client"
			report.Issues = []model.ReconcileIssue{{Order: segment.From, Kind: model.AuditEvidenceUnavailable, Detail: report.Detail}}
			round.Unavailable++
		default:
			fetchCtx, cancel := context.WithTimeout(ctx, auditEvidenceTimeout)
			reportPage, fetchErr := client.Receipts(fetchCtx, batch.DeviceID, segment.From, segment.To,
				int(segment.To-segment.From+1))
			cancel()
			if fetchErr != nil {
				report.Status = model.AuditSegmentUnavailable
				report.Recheckable = false
				report.Detail = auditFailureDetail(fetchErr)
				report.Issues = []model.ReconcileIssue{{
					Order: segment.From, Kind: model.AuditEvidenceUnavailable, Detail: model.Code(fetchErr),
				}}
				round.Unavailable++
			} else {
				report.Status = model.AuditSegmentCaptured
				report.Recheckable = true
				report.Rows = len(reportPage.Rows)
				physical := make(map[int64]model.Receipt, len(reportPage.Rows))
				segmentReceipts := make([]model.Receipt, 0, len(reportPage.Rows))
				for _, receipt := range reportPage.Rows {
					physical[receipt.Order] = receipt
					segmentReceipts = append(segmentReceipts, receipt)
					receiptRecords = append(receiptRecords, ledger.AuditBatchReceiptRecord{Receipt: receipt})
				}
				raw, _ := json.Marshal(segmentReceipts)
				report.Digest = model.Digest(raw)
				report.Issues = buildAuditIssues(segment.From, segment.To,
					commandsInRange(commands, segment.From, segment.To), physical)
				round.Captured++
			}
		}
		round.Issues = append(round.Issues, report.Issues...)
		round.IssueCount += len(report.Issues)
		reports = append(reports, report)
	}
	if round.Unavailable > 0 {
		round.Status = model.AuditRecheckPartial
	}
	if _, err := s.Store.SaveAuditRecheck(ctx, round, reports, receiptRecords); err != nil {
		return model.AuditRecheckRound{}, err
	}
	return s.Store.AuditRecheck(ctx, id, roundID)
}

func (s Coordinator) recheckAuditBatch(r *http.Request) (model.AuditRecheckRound, error) {
	id := r.PathValue("batch")
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return model.AuditRecheckRound{}, err
	}
	return s.runAuditRecheck(r.Context(), id)
}

func (s Coordinator) listAuditRechecks(r *http.Request) (model.Page[model.AuditRecheckRound], error) {
	id := r.PathValue("batch")
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return model.Page[model.AuditRecheckRound]{}, err
	}
	rounds, err := s.Store.AuditRechecks(r.Context(), id)
	if err != nil {
		return model.Page[model.AuditRecheckRound]{}, err
	}
	return model.Page[model.AuditRecheckRound]{Rows: rounds}, nil
}

func (s Coordinator) getAuditRecheck(r *http.Request) (model.AuditRecheckRound, error) {
	id := r.PathValue("batch")
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return model.AuditRecheckRound{}, err
	}
	return s.Store.AuditRecheck(r.Context(), id, r.PathValue("round"))
}
