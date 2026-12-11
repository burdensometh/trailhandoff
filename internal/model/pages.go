package model

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
)

type Page[T any] struct {
	Rows []T    `json:"rows"`
	Next string `json:"next,omitempty"`
	At   int64  `json:"at,omitempty"`
}

type Cursor struct {
	Scope string `json:"s"`
	After int64  `json:"a,omitempty"`
	Key   string `json:"k,omitempty"`
	At    int64  `json:"t,omitempty"`
}

func (c Cursor) Encode() string {
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
}

func DecodeCursor(encoded, scope string) (Cursor, error) {
	if encoded == "" {
		return Cursor{Scope: scope}, nil
	}
	var c Cursor
	if len(encoded) > 1024 {
		return c, Fail("invalid", "cursor exceeds size limit")
	}
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || json.Unmarshal(data, &c) != nil || c.Scope != scope ||
		c.After < 0 || c.At < 0 || (c.At > 0 && c.After > c.At) {
		return c, Fail("invalid", "cursor is invalid for this query")
	}
	return c, nil
}

func PageSize(value string, fallback int) (int, error) {
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 || n > MaxPage {
		return 0, Fail("invalid", "page size must be between 1 and 200")
	}
	return n, nil
}

type Inventory struct {
	DeviceID       string   `json:"device"`
	AppliedThrough int64    `json:"applied_through"`
	Samples        []Sample `json:"samples"`
	Next           string   `json:"next,omitempty"`
}

type ReconcileIssue struct {
	Order     int64  `json:"order"`
	CommandID string `json:"command,omitempty"`
	Kind      string `json:"kind"`
	Detail    string `json:"detail,omitempty"`
}

type DeviceAudit struct {
	Device   Device           `json:"device"`
	Through  int64            `json:"through"`
	From     int64            `json:"from"`
	Examined int              `json:"examined"`
	Issues   []ReconcileIssue `json:"issues"`
	Next     string           `json:"next,omitempty"`
}

type DeviceMetrics struct {
	DeviceID      string `json:"device"`
	Order         int64  `json:"order"`
	Retained      int    `json:"retained"`
	Removed       int    `json:"removed"`
	Applied       int64  `json:"applied"`
	Cancelled     int64  `json:"cancelled"`
	Replays       uint64 `json:"replays"`
	JournalBytes  int64  `json:"journal_bytes"`
	SealedBytes   int64  `json:"sealed_bytes"`
	SealedThrough int64  `json:"sealed_through"`
	Segments      int    `json:"segments"`
	TailRecovered int64  `json:"tail_recovered"`
}

type WorkerStats struct {
	Deliveries  uint64 `json:"deliveries"`
	Invalid     uint64 `json:"invalid"`
	Stale       uint64 `json:"stale"`
	Waiting     uint64 `json:"waiting"`
	AlreadyDone uint64 `json:"already_done"`
	Confirmed   uint64 `json:"confirmed"`
	Errors      uint64 `json:"errors"`
}

type PumpStats struct {
	Scans     uint64 `json:"scans"`
	Published uint64 `json:"published"`
	Errors    uint64 `json:"errors"`
}
