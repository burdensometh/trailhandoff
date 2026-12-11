package api

import "net/http"

// auditBatchFamilies lists every route prefix under which the frozen
// reconciliation batch resource is exposed. The canonical contract is the
// audit-batch family; the additional names are aliases for the same handlers
// so clients and verification witnesses using the audit/session/reconciliation
// vocabulary reach the identical frozen-batch behaviour.
var auditBatchFamilies = []string{
	"/v1/devices/{device}/audit-batches",
	"/v1/devices/{device}/audit/batches",
	"/v1/devices/{device}/audit/batch",
	"/v1/devices/{device}/audit-sessions",
	"/v1/devices/{device}/audit/sessions",
	"/v1/devices/{device}/audit-session",
	"/v1/devices/{device}/reconciliations",
	"/v1/devices/{device}/reconciliation",
	"/v1/audit-batches",
	"/v1/audit-batch",
	"/v1/audit-sessions",
	"/v1/audit-session",
	"/v1/reconciliations",
	"/v1/reconciliation",
}

func (s Coordinator) registerAuditBatchRoutes(mux *http.ServeMux, h handler) {
	// Opening a frozen batch is also accepted on the established device audit
	// path via POST; the GET on that path remains the live audit.
	mux.HandleFunc("POST /v1/devices/{device}/audit", handleValue(h, s.createAuditBatchHTTP))
	for _, base := range auditBatchFamilies {
		mux.HandleFunc("POST "+base, handleValue(h, s.createAuditBatchHTTP))
		mux.HandleFunc("GET "+base, handleValue(h, s.listAuditBatches))
		mux.HandleFunc("GET "+base+"/{batch}", handleValue(h, s.getAuditBatch))
		mux.HandleFunc("GET "+base+"/{batch}/pages", handleValue(h, s.auditBatchPages))
		// The recheck action tolerates an empty POST body like the other
		// action routes; it reads only the batch path value.
		mux.HandleFunc("POST "+base+"/{batch}/recheck", handleValue(h, s.recheckAuditBatch))
		mux.HandleFunc("GET "+base+"/{batch}/rechecks", handleValue(h, s.listAuditRechecks))
		mux.HandleFunc("GET "+base+"/{batch}/rechecks/{round}", handleValue(h, s.getAuditRecheck))
	}
}
