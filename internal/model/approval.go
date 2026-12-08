package model

import (
	"encoding/json"
	"time"
)

const MaxApprovalDevices = 100000

// ApprovalDraft is the operator request to bind a reviewable batch of lane
// movements to a fully traceable device manifest.
type ApprovalDraft struct {
	Operator string `json:"operator"`
	Moves    []Move `json:"moves"`
}

func (d ApprovalDraft) Validate() error {
	if err := Name(d.Operator, "operator"); err != nil {
		return err
	}
	if len(d.Moves) == 0 || len(d.Moves) > MaxMoves {
		return Fail("invalid", "approval must specify between 1 and 32 lanes")
	}
	seen := map[string]bool{}
	for _, move := range d.Moves {
		if err := Name(move.LaneID, "lane id"); err != nil {
			return err
		}
		if seen[move.LaneID] || move.FromEpoch < 1 || !ValidOwner(move.To) {
			return Fail("invalid", "invalid or repeated lane movement")
		}
		seen[move.LaneID] = true
	}
	return nil
}

// ManifestEntry is one bound device row: the device, the lane it belonged to
// when the approval was bound, and its fixed simulator placement.
type ManifestEntry struct {
	DeviceID  string `json:"device"`
	LaneID    string `json:"lane"`
	Simulator string `json:"simulator"`
}

// ManifestLane is the bound route and complete device membership for one lane.
type ManifestLane struct {
	LaneID    string          `json:"lane"`
	Owner     string          `json:"owner"`
	Epoch     int64           `json:"epoch"`
	To        string          `json:"to"`
	Devices   []ManifestEntry `json:"devices"`
	Digest    string          `json:"digest"`
	ChangedAt time.Time       `json:"changed_at"`
}

// LaneDigest folds the route and the complete ordered device membership into
// one traceable digest. Membership includes each device's fixed placement, so
// a device reassigned to another simulator is a manifest change as well.
func (m ManifestLane) DigestValue() string {
	body, _ := json.Marshal(struct {
		Lane    string          `json:"lane"`
		Owner   string          `json:"owner"`
		Epoch   int64           `json:"epoch"`
		To      string          `json:"to"`
		Devices []ManifestEntry `json:"devices"`
	}{Lane: m.LaneID, Owner: m.Owner, Epoch: m.Epoch, To: m.To, Devices: m.Devices})
	return Digest(body)
}

// ManifestDigest folds every bound lane digest into one batch-wide digest.
func ManifestDigest(lanes []ManifestLane) string {
	lanes = append([]ManifestLane(nil), lanes...)
	digests := make([]string, len(lanes))
	for i := range lanes {
		digests[i] = lanes[i].Digest
	}
	body, _ := json.Marshal(digests)
	return Digest(body)
}

// Approval is the persisted, fully traceable device manifest bound to a batch.
type Approval struct {
	ID             string         `json:"id"`
	Operator       string         `json:"operator"`
	ManifestDigest string         `json:"manifest_digest"`
	DeviceCount    int            `json:"device_count"`
	Lanes          []ManifestLane `json:"lanes,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
}

// ApprovalPage presents bound manifest rows over stable keyset pagination.
// The manifest itself is fixed at binding time, so new devices joining later
// never shift earlier pages.
type ApprovalPage struct {
	Approval Approval        `json:"approval"`
	Rows     []ManifestEntry `json:"rows"`
	Next     string          `json:"next,omitempty"`
}

// ManifestDrift names the first lane whose membership or route diverged from
// the bound manifest.
type ManifestDrift struct {
	LaneID string `json:"lane"`
	Kind   string `json:"kind"`
	Detail string `json:"detail"`
}

// ManifestCheck reports whether a bound manifest still matches live state.
// Command progress (cleanup grants, issued commands, receipts) is deliberately
// excluded: in-flight cleanup and continued issuing must not invalidate an
// approval whose device membership and route ownership are unchanged.
type ManifestCheck struct {
	ApprovalID string         `json:"approval"`
	Current    bool           `json:"current"`
	Digest     string         `json:"manifest_digest"`
	Drift      *ManifestDrift `json:"drift,omitempty"`
}

// SubmittedCutover is the outcome of committing an approval: either the
// movements applied, or the unchanged manifest confirmation for a dry run.
type SubmittedCutover struct {
	Approval  string        `json:"approval"`
	Movements []Movement    `json:"movements,omitempty"`
	Check     ManifestCheck `json:"check"`
}
