package api

import (
	"trailhandoff/internal/model"
)

// buildAuditIssues compares coordinator command records with physical
// receipts for one order window. It is the single comparison engine shared by
// the live audit endpoint and the frozen batch pages/recheck rounds, so the
// same evidence yields the same issue kinds everywhere.
//
// The physical map is consumed (orders are deleted) so receipts at positions
// without a coordinator command surface as unknown_physical_effect.
func buildAuditIssues(start, stop int64, entries []model.Command, physical map[int64]model.Receipt) []model.ReconcileIssue {
	issues := []model.ReconcileIssue{}
	for _, command := range entries {
		receipt, present := physical[command.Order]
		delete(physical, command.Order)
		if kind := compareEvidence(command, receipt, present); kind != "" {
			issues = append(issues, model.ReconcileIssue{
				Order: command.Order, CommandID: command.ID, Kind: kind,
			})
		}
	}
	for position := start; position <= stop; position++ {
		if receipt, ok := physical[position]; ok {
			issues = append(issues, model.ReconcileIssue{
				Order: position, CommandID: receipt.CommandID, Kind: "unknown_physical_effect",
			})
		}
	}
	return issues
}
