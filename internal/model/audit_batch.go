package model

import (
	"encoding/json"
	"time"
)

// Frozen reconciliation batches ("audit batches") pin one device's
// coordination records and physical device evidence to a single fixed order
// boundary. Every resume read serves the frozen rows, so a late report
// arriving after the batch was opened can never change the same continuation
// position's differences. A freshly opened batch takes a new snapshot at the
// current submission head and therefore observes the latest processing.
const (
	AuditBatchComplete = "complete"
	AuditBatchPartial  = "partial"

	AuditSegmentCaptured    = "captured"
	AuditSegmentUnavailable = "unavailable"

	AuditRecheckComplete = "complete"
	AuditRecheckPartial  = "partial"

	// AuditEvidenceUnavailable is the issue kind attached to a frozen boundary
	// segment whose device evidence could not be retrieved (terminal offline,
	// timeout or simulator error). It reuses the live audit vocabulary so
	// existing witnesses and operators recognise the observation.
	AuditEvidenceUnavailable = "simulator_unavailable"

	DefaultAuditPageSize = 25
)

// AuditBatchCreate is the request that opens a frozen reconciliation batch.
// Device is taken from the path on the nested routes and from the body on the
// top-level resource route.
type AuditBatchCreate struct {
	Device   string `json:"device,omitempty"`
	Operator string `json:"operator,omitempty"`
	// Through pins the inclusive upper device order of the fixed boundary.
	// Zero means the device's current admitted submission head at creation.
	Through int64 `json:"through,omitempty"`
	// PageSize is the read page size and the evidence capture segment size.
	// Page, Limit and Size are accepted as common size aliases.
	PageSize int `json:"page_size,omitempty"`
	Page     int `json:"page,omitempty"`
	Limit    int `json:"limit,omitempty"`
	Size     int `json:"size,omitempty"`
}

// Normalize validates the request and returns the effective segment/page size.
func (c AuditBatchCreate) Normalize() (string, int, error) {
	device := c.Device
	if err := Name(device, "device"); err != nil {
		return "", 0, err
	}
	if c.Operator != "" {
		if err := Name(c.Operator, "operator"); err != nil {
			return "", 0, err
		}
	}
	if c.Through < 0 || c.Through > MaxSequence {
		return "", 0, Fail("invalid", "through must be a positive device order or zero for the current head")
	}
	size := c.PageSize
	if size == 0 {
		size = c.Page
	}
	if size == 0 {
		size = c.Limit
	}
	if size == 0 {
		size = c.Size
	}
	if size == 0 {
		size = DefaultAuditPageSize
	}
	if size < 1 || size > MaxPage {
		return "", 0, Fail("invalid", "page size must be between 1 and 200")
	}
	return device, size, nil
}

// AuditSegment is one fixed order range inside a batch boundary. Segments are
// the unit in which physical evidence is captured and later rechecked.
type AuditSegment struct {
	Index           int              `json:"index"`
	From            int64            `json:"from"`
	To              int64            `json:"to"`
	Status          string           `json:"status"`
	ObservedThrough int64            `json:"observed_through,omitempty"`
	Rows            int              `json:"rows"`
	Digest          string           `json:"digest,omitempty"`
	Detail          string           `json:"detail,omitempty"`
	Issues          []ReconcileIssue `json:"issues,omitempty"`
	CapturedAt      time.Time        `json:"captured_at,omitempty"`
}

// AuditBatch is the immutable coordination/evidence snapshot for one device.
type AuditBatch struct {
	ID                  string         `json:"id"`
	DeviceID            string         `json:"device"`
	Simulator           string         `json:"simulator"`
	Operator            string         `json:"operator,omitempty"`
	Through             int64          `json:"through"`
	Boundary            int64          `json:"boundary"`
	From                int64          `json:"from"`
	PageSize            int            `json:"page_size"`
	Status              string         `json:"status"`
	ManifestDigest      string         `json:"manifest_digest"`
	CommandCount        int            `json:"command_count"`
	EvidenceCount       int            `json:"evidence_count"`
	IssueCount          int            `json:"issue_count"`
	SegmentCount        int            `json:"segment_count"`
	CapturedSegments    int            `json:"captured_segments"`
	UnavailableSegments int            `json:"unavailable_segments"`
	RecheckCount        int            `json:"recheck_count"`
	CreatedAt           time.Time      `json:"created_at"`
	Segments            []AuditSegment `json:"segments,omitempty"`
}

// AuditBatchPage is one continuation page over the frozen batch. It mirrors
// DeviceAudit's JSON shape so existing audit readers can consume it, with the
// batch identity and the intersecting fixed segments added.
type AuditBatchPage struct {
	Device   Device           `json:"device"`
	BatchID  string           `json:"batch"`
	Frozen   bool             `json:"frozen"`
	Through  int64            `json:"through"`
	From     int64            `json:"from"`
	Examined int              `json:"examined"`
	Issues   []ReconcileIssue `json:"issues"`
	Segment  *AuditSegment    `json:"segment,omitempty"`
	Segments []AuditSegment   `json:"segments,omitempty"`
	Next     string           `json:"next,omitempty"`
}

// AuditSegmentRecheck reports what a recovery recheck found for one original
// boundary segment that was unavailable when the batch was frozen.
type AuditSegmentRecheck struct {
	Index       int              `json:"index"`
	From        int64            `json:"from"`
	To          int64            `json:"to"`
	Status      string           `json:"status"`
	Recheckable bool             `json:"recheckable"`
	Rows        int              `json:"rows"`
	Digest      string           `json:"digest,omitempty"`
	Detail      string           `json:"detail,omitempty"`
	Issues      []ReconcileIssue `json:"issues"`
}

// AuditRecheckRound is an immutable, separately recorded verification pass
// over the batch's originally unavailable segments. It never mutates the
// frozen batch pages: new evidence is reported here, not merged into the old
// batch.
type AuditRecheckRound struct {
	ID          string                `json:"id"`
	BatchID     string                `json:"batch"`
	Round       int                   `json:"round"`
	Status      string                `json:"status"`
	IssueCount  int                   `json:"issue_count"`
	Captured    int                   `json:"captured"`
	Unavailable int                   `json:"unavailable"`
	CreatedAt   time.Time             `json:"created_at"`
	Segments    []AuditSegmentRecheck `json:"segments"`
	Issues      []ReconcileIssue      `json:"issues"`
}

// AuditManifestContent is the deterministic content folded into a batch
// manifest digest. The command rows are the frozen coordinator records and
// the segments carry the fixed boundary and evidence observations.
type AuditManifestContent struct {
	Device   string         `json:"device"`
	Through  int64          `json:"through"`
	PageSize int            `json:"page_size"`
	Commands []Command      `json:"commands"`
	Segments []AuditSegment `json:"segments"`
}

// AuditManifestDigest returns the stable digest of the frozen batch content.
func AuditManifestDigest(content AuditManifestContent) string {
	if content.Commands == nil {
		content.Commands = []Command{}
	}
	if content.Segments == nil {
		content.Segments = []AuditSegment{}
	}
	body, _ := json.Marshal(content)
	return Digest(body)
}

// AuditBatchCursorScope returns the cursor scope for a batch.
func AuditBatchCursorScope(id string) string { return "audit-batch/" + id }

// AuditBatchListScope returns the keyset scope for listing a device's batches.
func AuditBatchListScope(device string) string { return "audit-batches/" + device }
