package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
)

// ReportBudget is the hard on-the-wire size budget for a single regular
// report response that may carry a long deletion detail. A batch cleanup can
// remove up to MaxSamples identifiers, whose inline JSON alone is far larger
// than this budget; such reports externalize the ordered list to the detail
// pagination resource and carry a verifiable manifest instead.
const ReportBudget = 64 << 10 // 64 KiB

const (
	// DetailKindRemovedSamples identifies the ordered list of sample IDs a
	// terminal cleanup receipt physically removed.
	DetailKindRemovedSamples = "removed-samples"

	// DetailDefaultLimit is the page size used when a detail request omits
	// limit. Every detail page is additionally chunked by the wire budget so
	// that even maximally long sample identifiers cannot push a page over
	// ReportBudget.
	DetailDefaultLimit = 64

	// detailBudgetReserve leaves room for the JSON envelope, the encoder
	// newline and any wrapper fields embedded alongside a first detail page.
	detailBudgetReserve = 512
)

// Detail is both the verifiable deletion-detail manifest and one bounded page
// of the original ordered removal list. The manifest header fields are
// repeated on every page so each response is independently checkable.
type Detail struct {
	Kind string `json:"kind"`

	// ID is the stable identity of this exact detail list. It is the canonical
	// content digest of the ordered removed identifiers, so a late report, a
	// retry, an executor replay or a process/terminal reopen always resolves
	// to the same identifier for the same physical receipt.
	ID string `json:"id"`

	CommandID string `json:"command"`
	DeviceID  string `json:"device"`
	Order     int64  `json:"order"`
	Outcome   string `json:"outcome"`

	// Count is the total number of original detail entries (the full list
	// length, not the number of rows in this page).
	Count int `json:"count"`

	// Digest is sha256 over the compact canonical JSON array of the complete
	// ordered removed-identifier list.
	Digest string `json:"digest"`

	// DetailDigest mirrors Digest under the explicit manifest name used by
	// operators and external witnesses.
	DetailDigest string `json:"detail_digest,omitempty"`

	// EffectDigest commits the whole sealed Receipt, including this list.
	EffectDigest string `json:"effect_digest"`

	// Path is the pagination resource that serves the complete list.
	Path string `json:"path,omitempty"`

	// Limit is the requested maximum number of rows in this page.
	Limit int `json:"limit,omitempty"`

	// Rows is this page's slice of the original removed sample IDs, in the
	// receipt's canonical sorted order.
	Rows []string `json:"rows"`

	// Next is the continuation cursor; empty when the complete list has been
	// returned.
	Next string `json:"next,omitempty"`
}

// DetailDigest returns the stable content digest of an ordered removal list.
// The list is the receipt's validated, unique and sorted identifier sequence,
// and compact JSON encoding of []string is deterministic across runtimes for
// the restricted sample-id alphabet.
func DetailDigest(removed []string) string {
	body, _ := json.Marshal(removed)
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// DetailManifest builds the manifest header for a sealed receipt.
func DetailManifest(r Receipt) Detail {
	digest := DetailDigest(r.Removed)
	return Detail{
		Kind:         DetailKindRemovedSamples,
		ID:           digest,
		CommandID:    r.CommandID,
		DeviceID:     r.DeviceID,
		Order:        r.Order,
		Outcome:      r.Outcome,
		Count:        len(r.Removed),
		Digest:       digest,
		DetailDigest: digest,
		EffectDigest: r.EffectDigest,
		Rows:         []string{},
	}
}

// DetailScope returns the cursor scope for a command-scoped detail resource.
func CommandDetailScope(commandID string) string { return "command-details/" + commandID }

// JournalDetailScope returns the cursor scope for a simulator journal detail
// resource, which is namespaced by device as well as command.
func JournalDetailScope(deviceID, commandID string) string {
	return "journal-details/" + deviceID + "/" + commandID
}

// DetailPage builds one budget-bounded page of a receipt's original removal
// detail. cursor is an opaque Cursor whose After is the count offset; limit is
// the maximum number of entries per page (1..MaxPage, zero selects the
// default). maxBytes bounds the encoded page; ReportBudget is used when it is
// zero. The returned cursor (Detail.Next) is scoped to scope and can be fed
// back verbatim.
func DetailPage(r Receipt, scope, cursor string, limit int, maxBytes int) (Detail, error) {
	if limit == 0 {
		limit = DetailDefaultLimit
	}
	if limit < 1 || limit > MaxPage {
		return Detail{}, Fail("invalid", "page size must be between 1 and 200")
	}
	if maxBytes <= 0 {
		maxBytes = ReportBudget
	}
	c, err := DecodeCursor(cursor, scope)
	if err != nil {
		return Detail{}, err
	}
	total := len(r.Removed)
	if c.After < 0 || c.After > int64(total) {
		return Detail{}, Fail("invalid", "detail cursor is outside the complete detail list")
	}
	start := int(c.After)
	end := min(start+limit, total)
	page := DetailManifest(r)
	page.Limit = limit
	page.Rows = copyRows(r.Removed, start, end)

	// Byte-budget chunking is a safety net for maximal-length identifiers:
	// shrink the page tail until the encoded response (including the JSON
	// encoder newline) stays inside the budget. Offset cursors keep the
	// stream complete regardless of the resulting variable page size.
	for end > start && encodedDetailSize(page) > maxBytes-detailBudgetReserve {
		end--
		page.Rows = copyRows(r.Removed, start, end)
	}
	if end < total {
		c.After = int64(end)
		page.Next = c.Encode()
	}
	return page, nil
}

// copyRows returns an independent, always-non-nil slice for the offset window
// so empty pages encode as [] rather than null.
func copyRows(ids []string, start, end int) []string {
	rows := make([]string, end-start)
	copy(rows, ids[start:end])
	return rows
}

func encodedDetailSize(page Detail) int {
	body, err := json.Marshal(page)
	if err != nil {
		return ReportBudget + 1
	}
	return len(body) + 1 // json.Encoder appends a newline
}

// DetailCursorAfter encodes a raw count offset as a detail cursor. It supports
// simple ?after=/ ?offset= clients in addition to the opaque cursor.
func DetailCursorAfter(scope string, after int64) (string, error) {
	if after < 0 || after > MaxSamples {
		return "", Fail("invalid", "detail offset is out of range")
	}
	return Cursor{Scope: scope, After: after}.Encode(), nil
}

// ParseDetailOffset parses a plain offset query value.
func ParseDetailOffset(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 || value > MaxSamples {
		return 0, Fail("invalid", "detail offset must be between 0 and 4096")
	}
	return value, nil
}

// VerifyDetail recomputes the manifest digest over an assembled complete list
// and checks it against the manifest and the receipt effect commitment.
func (d Detail) VerifyDetail(ids []string, effectDigest string) error {
	if d.Count != len(ids) {
		return Fail("proof_mismatch", "detail count does not match the assembled list")
	}
	if ids == nil {
		ids = []string{} // canonical empty list is JSON [], not null
	}
	if DetailDigest(ids) != d.Digest || d.Digest != d.ID {
		return Fail("proof_mismatch", "detail digest mismatch")
	}
	if effectDigest != "" && d.EffectDigest != effectDigest {
		return Fail("proof_mismatch", "detail manifest is not bound to the terminal receipt")
	}
	return nil
}
