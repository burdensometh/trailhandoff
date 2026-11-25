package api

import (
	"context"
	"net/http"
	"time"

	"trailhandoff/internal/model"
)

func (s Coordinator) audit(r *http.Request) (model.DeviceAudit, error) {
	q := r.URL.Query()
	limit, err := model.PageSize(q.Get("limit"), 25)
	if err != nil {
		return model.DeviceAudit{}, err
	}
	id := r.PathValue("device")
	cursor, err := model.DecodeCursor(q.Get("cursor"), "audit/"+id)
	if err != nil {
		return model.DeviceAudit{}, err
	}
	dev, err := s.Store.Device(r.Context(), id)
	if err != nil {
		return model.DeviceAudit{}, err
	}
	if q.Get("cursor") == "" {
		cursor.At = dev.Admitted
	}
	if cursor.At > dev.Admitted {
		return model.DeviceAudit{}, model.Fail("invalid", "audit cursor exceeds device submission head")
	}
	start := cursor.After + 1
	out := model.DeviceAudit{Device: dev, Through: cursor.At, From: start, Issues: []model.ReconcileIssue{}}
	if start > cursor.At {
		return out, nil
	}
	stop := min(cursor.At, start+int64(limit)-1)
	entries, err := s.Store.Window(r.Context(), id, start, stop, limit)
	if err != nil {
		return out, err
	}
	client := s.Devices[dev.Simulator]
	if client == nil {
		return out, model.Fail("service_unavailable", "device placement not configured")
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	report, err := client.Receipts(ctx, id, start, stop, limit)
	if err != nil {
		out.Issues = append(out.Issues, model.ReconcileIssue{Order: start, Kind: "simulator_unavailable", Detail: model.Code(err)})
		out.Next = cursor.Encode()
		return out, nil
	}
	out.Examined = len(entries)
	physical := make(map[int64]model.Receipt, len(report.Rows))
	for _, receipt := range report.Rows {
		physical[receipt.Order] = receipt
	}
	for _, command := range entries {
		receipt, present := physical[command.Order]
		delete(physical, command.Order)
		kind := compareEvidence(command, receipt, present)
		if kind != "" {
			out.Issues = append(out.Issues, model.ReconcileIssue{Order: command.Order, CommandID: command.ID, Kind: kind})
		}
	}
	for position := start; position <= stop; position++ {
		if receipt, ok := physical[position]; ok {
			out.Issues = append(out.Issues, model.ReconcileIssue{
				Order: position, CommandID: receipt.CommandID, Kind: "unknown_physical_effect",
			})
		}
	}
	if stop < cursor.At {
		cursor.After = stop
		out.Next = cursor.Encode()
	}
	return out, nil
}

func compareEvidence(command model.Command, receipt model.Receipt, present bool) string {
	if !present {
		if command.Receipt != nil {
			return "missing_physical_receipt"
		}
		return ""
	}
	if receipt.CommandID != command.ID || receipt.DeviceID != command.DeviceID {
		return "different_command"
	}
	if receipt.Seal().EffectDigest != receipt.EffectDigest {
		return "damaged_physical_proof"
	}
	if command.Receipt == nil {
		if command.Grant == nil {
			return "authorization_not_observed"
		}
		return "awaiting_report"
	}
	if command.Receipt.EffectDigest != receipt.EffectDigest {
		return "different_effect"
	}
	return ""
}
