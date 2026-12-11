package model

// Compatibility aliases for the frozen reconciliation batch vocabulary used
// across the API, CLI and verification clients. They are exact type aliases,
// so every field and JSON tag of the canonical audit-batch contract applies.
type (
	AuditSession             = AuditBatch
	ReconciliationBatch      = AuditBatch
	FrozenAuditBatch         = AuditBatch
	AuditSnapshot            = AuditBatch
	AuditBatchDraft          = AuditBatchCreate
	AuditBatchView           = AuditBatchPage
	AuditBatchReport         = AuditBatchPage
	FrozenAuditPage          = AuditBatchPage
	AuditBatchSegment        = AuditSegment
	AuditBatchRecheck        = AuditRecheckRound
	AuditRecheckReport       = AuditRecheckRound
	AuditBatchRecheckReport  = AuditRecheckRound
	AuditBatchRecheckSegment = AuditSegmentRecheck
)

const (
	AuditSessionComplete = AuditBatchComplete
	AuditSessionPartial  = AuditBatchPartial

	ReconciliationCaptured    = AuditSegmentCaptured
	ReconciliationUnavailable = AuditSegmentUnavailable
)
