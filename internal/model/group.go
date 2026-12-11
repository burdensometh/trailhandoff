package model

import (
	"time"
)

// DispatchGroup is the stable identity of a duty crew's dispatch channel.
// Personnel changes move the active issuer seat through explicit handovers
// without changing the group's request namespace.
type DispatchGroup struct {
	ID           string    `json:"id"`
	ActiveIssuer string    `json:"active_issuer"`
	Version      int64     `json:"version"`
	Operator     string    `json:"operator"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// GroupInput registers a dispatch group with its founding issuer.
type GroupInput struct {
	ID       string `json:"id"`
	Issuer   string `json:"issuer"`
	Operator string `json:"operator"`
}

func (in GroupInput) Validate() error {
	if err := Name(in.ID, "group id"); err != nil {
		return err
	}
	if err := Name(in.Issuer, "issuer"); err != nil {
		return err
	}
	if in.Operator != "" {
		if err := Name(in.Operator, "operator"); err != nil {
			return err
		}
	}
	return nil
}

// HandoverInput transfers dispatch authority for one group from the current
// active issuer (From) to a new seat (To). From is an optimistic precondition
// on the group's current authority, mirroring a lane cutover's from_epoch.
type HandoverInput struct {
	Operator       string `json:"operator"`
	From           string `json:"from"`
	To             string `json:"to"`
	Reason         string `json:"reason"`
	IdempotencyKey string `json:"idempotency_key"`
}

func (in HandoverInput) Validate() error {
	if err := Name(in.Operator, "operator"); err != nil {
		return err
	}
	if err := Name(in.From, "from issuer"); err != nil {
		return err
	}
	if err := Name(in.To, "to issuer"); err != nil {
		return err
	}
	if in.From == in.To {
		return Fail("invalid", "handover must name a different outgoing and incoming issuer")
	}
	if len(in.Reason) > MaxReason {
		return Fail("invalid", "reason must be at most 256 characters")
	}
	if in.IdempotencyKey != "" {
		if err := Name(in.IdempotencyKey, "idempotency key"); err != nil {
			return err
		}
	}
	return nil
}

// Handover is one immutable row of the group authority ledger.
type Handover struct {
	GroupID        string    `json:"group"`
	Version        int64     `json:"version"`
	FromIssuer     string    `json:"from"`
	ToIssuer       string    `json:"to"`
	Operator       string    `json:"operator"`
	Reason         string    `json:"reason,omitempty"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	At             time.Time `json:"at"`
}

// HandoverResult returns the ledger row together with the group state after
// the transfer. Replayed is true when a repeated handover request returned
// the already-committed transfer instead of advancing the boundary.
type HandoverResult struct {
	Handover
	Group    DispatchGroup `json:"group"`
	Replayed bool          `json:"replayed"`
}
