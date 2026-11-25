package model

import "time"

type TransferDevice struct {
	ID        string        `json:"id"`
	Simulator string        `json:"simulator"`
	Admitted  int64         `json:"admitted"`
	Completed int64         `json:"completed"`
	Head      *TransferHead `json:"head,omitempty"`
}

type TransferHead struct {
	CommandID     string        `json:"command"`
	Order         int64         `json:"order"`
	State         string        `json:"state"`
	Authorization *GrantSummary `json:"authorization,omitempty"`
	AdmittedAt    time.Time     `json:"admitted_at"`
}

type TransferPage struct {
	Lane Lane             `json:"lane"`
	Rows []TransferDevice `json:"rows"`
	Next string           `json:"next,omitempty"`
}

type FleetAuditEntry struct {
	DeviceID       string `json:"device"`
	AuditedThrough int64  `json:"audited_through"`
	Examined       int64  `json:"examined"`
	Observations   int    `json:"observations"`
	Complete       bool   `json:"complete"`
	Next           string `json:"next,omitempty"`
	Failure        string `json:"failure,omitempty"`
}
