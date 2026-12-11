package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"trailhandoff/internal/model"
)

const groupFields = `id, active_issuer, version, operator_name, created_at, updated_at`

const handoverFields = `group_id, version, from_issuer, to_issuer, operator_name, reason, idempotency_key, handed_at`

func readGroup(row scanner) (model.DispatchGroup, error) {
	var group model.DispatchGroup
	err := row.Scan(&group.ID, &group.ActiveIssuer, &group.Version, &group.Operator,
		&group.CreatedAt, &group.UpdatedAt)
	return group, err
}

func readHandover(row scanner) (model.Handover, error) {
	var handover model.Handover
	err := row.Scan(&handover.GroupID, &handover.Version, &handover.FromIssuer, &handover.ToIssuer,
		&handover.Operator, &handover.Reason, &handover.IdempotencyKey, &handover.At)
	return handover, err
}

// RegisterGroup creates a dispatch group anchored to its founding issuer.
// Re-registering the same group with the same active issuer is idempotent and
// rebinds that issuer's earlier commands into the group namespace.
func (s *Store) RegisterGroup(ctx context.Context, in model.GroupInput) (model.DispatchGroup, error) {
	if err := in.Validate(); err != nil {
		return model.DispatchGroup{}, err
	}
	var group model.DispatchGroup
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(155018)"); err != nil {
			return err
		}
		existing, err := readGroup(tx.QueryRow(ctx,
			"SELECT "+groupFields+" FROM dispatch_groups WHERE id=$1", in.ID))
		if err == nil {
			if existing.ActiveIssuer != in.Issuer {
				return model.Fail("conflict", fmt.Sprintf(
					"dispatch group %q is held by %q at revision %d; move authority with a handover",
					in.ID, existing.ActiveIssuer, existing.Version))
			}
			group = existing
			return rebindChain(ctx, tx, in.ID)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err := checkIssuerFree(ctx, tx, in.Issuer, in.ID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO dispatch_groups (id, active_issuer, version, operator_name)
			VALUES ($1, $2, 1, $3)`, in.ID, in.Issuer, in.Operator); err != nil {
			return err
		}
		group, err = readGroup(tx.QueryRow(ctx, "SELECT "+groupFields+" FROM dispatch_groups WHERE id=$1", in.ID))
		if err != nil {
			return err
		}
		return rebindChain(ctx, tx, in.ID)
	})
	return group, err
}

// Handover records an explicit transfer of one group's dispatch authority.
// The transition is conditional on the outgoing issuer matching the current
// active seat, so duplicate or racing handovers cannot advance the boundary
// twice. The whole ledger lives in PostgreSQL, so coordinator restarts keep
// the boundary intact.
func (s *Store) Handover(ctx context.Context, groupID string, in model.HandoverInput) (model.HandoverResult, error) {
	if err := model.Name(groupID, "group id"); err != nil {
		return model.HandoverResult{}, err
	}
	if err := in.Validate(); err != nil {
		return model.HandoverResult{}, err
	}
	var result model.HandoverResult
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(155018)"); err != nil {
			return err
		}

		// A retried request carrying the same idempotency key returns the
		// original transfer without touching the group revision.
		if in.IdempotencyKey != "" {
			handover, err := readHandover(tx.QueryRow(ctx,
				"SELECT "+handoverFields+" FROM group_handovers WHERE group_id=$1 AND idempotency_key=$2",
				groupID, in.IdempotencyKey))
			if err == nil {
				if handover.FromIssuer != in.From || handover.ToIssuer != in.To ||
					handover.Operator != in.Operator || handover.Reason != in.Reason {
					return model.Fail("conflict", "idempotency key is already bound to a different handover")
				}
				group, gerr := readGroup(tx.QueryRow(ctx,
					"SELECT "+groupFields+" FROM dispatch_groups WHERE id=$1", groupID))
				if gerr != nil {
					return gerr
				}
				result = model.HandoverResult{Handover: handover, Group: group, Replayed: true}
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}

		group, exists, err := loadGroup(ctx, tx, groupID)
		if err != nil {
			return err
		}

		if !exists {
			// The group is established by its first handover: the named From
			// seat is the incumbent whose earlier commands join the group
			// namespace, and To becomes the active issuer at revision 1.
			if err := checkIssuerFree(ctx, tx, in.From, groupID); err != nil {
				return err
			}
			if err := checkIssuerFree(ctx, tx, in.To, groupID); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO dispatch_groups (id, active_issuer, version, operator_name)
				VALUES ($1, $2, 1, $3)`, groupID, in.To, in.Operator); err != nil {
				return err
			}
			handover, err := insertHandover(ctx, tx, groupID, 1, in)
			if err != nil {
				return err
			}
			if err := rebindChain(ctx, tx, groupID); err != nil {
				return err
			}
			group, err = readGroup(tx.QueryRow(ctx, "SELECT "+groupFields+" FROM dispatch_groups WHERE id=$1", groupID))
			if err != nil {
				return err
			}
			result = model.HandoverResult{Handover: handover, Group: group, Replayed: false}
			return nil
		}

		// A repeated submission of the latest transfer is an idempotent replay.
		latest, err := latestHandover(ctx, tx, groupID)
		if err == nil && latest.FromIssuer == in.From && latest.ToIssuer == in.To {
			result = model.HandoverResult{Handover: latest, Group: group, Replayed: true}
			return nil
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		if group.ActiveIssuer != in.From {
			return model.Fail("stale_authority", fmt.Sprintf(
				"dispatch group %q is held by %q at revision %d; handover expects outgoing issuer %q",
				groupID, group.ActiveIssuer, group.Version, in.From))
		}
		if err := checkIssuerFree(ctx, tx, in.To, groupID); err != nil {
			return err
		}

		version := group.Version + 1
		if _, err := tx.Exec(ctx, `UPDATE dispatch_groups
			SET active_issuer=$2, version=$3, operator_name=$4, updated_at=clock_timestamp()
			WHERE id=$1`, groupID, in.To, version, in.Operator); err != nil {
			return err
		}
		handover, err := insertHandover(ctx, tx, groupID, version, in)
		if err != nil {
			return err
		}
		if err := rebindChain(ctx, tx, groupID); err != nil {
			return err
		}
		group, err = readGroup(tx.QueryRow(ctx, "SELECT "+groupFields+" FROM dispatch_groups WHERE id=$1", groupID))
		if err != nil {
			return err
		}
		result = model.HandoverResult{Handover: handover, Group: group, Replayed: false}
		return nil
	})
	return result, err
}

func (s *Store) Group(ctx context.Context, id string) (model.DispatchGroup, error) {
	if err := model.Name(id, "group id"); err != nil {
		return model.DispatchGroup{}, err
	}
	group, err := readGroup(s.pool.QueryRow(ctx, "SELECT "+groupFields+" FROM dispatch_groups WHERE id=$1", id))
	return group, missing(err, "dispatch group")
}

func (s *Store) Groups(ctx context.Context, cursor string, limit int) (model.Page[model.DispatchGroup], error) {
	result := model.Page[model.DispatchGroup]{Rows: make([]model.DispatchGroup, 0, limit)}
	c, err := model.DecodeCursor(cursor, "dispatch-groups")
	if err != nil {
		return result, err
	}
	rows, err := s.pool.Query(ctx, "SELECT "+groupFields+" FROM dispatch_groups WHERE id>$1 ORDER BY id LIMIT $2",
		c.Key, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		group, err := readGroup(rows)
		if err != nil {
			return result, err
		}
		if len(result.Rows) == limit {
			c.Key = result.Rows[limit-1].ID
			result.Next = c.Encode()
			break
		}
		result.Rows = append(result.Rows, group)
	}
	return result, rows.Err()
}

func (s *Store) Handovers(ctx context.Context, id string, after int64, limit int) (model.Page[model.Handover], error) {
	result := model.Page[model.Handover]{Rows: make([]model.Handover, 0, limit)}
	if _, err := s.Group(ctx, id); err != nil {
		return result, err
	}
	rows, err := s.pool.Query(ctx, "SELECT "+handoverFields+`
		FROM group_handovers WHERE group_id=$1 AND version>$2 ORDER BY version LIMIT $3`, id, after, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		handover, err := readHandover(rows)
		if err != nil {
			return result, err
		}
		if len(result.Rows) == limit {
			result.Next = fmt.Sprintf("%d", result.Rows[limit-1].Version)
			break
		}
		result.Rows = append(result.Rows, handover)
	}
	return result, rows.Err()
}

func loadGroup(ctx context.Context, tx pgx.Tx, id string) (model.DispatchGroup, bool, error) {
	group, err := readGroup(tx.QueryRow(ctx,
		"SELECT "+groupFields+" FROM dispatch_groups WHERE id=$1 FOR UPDATE", id))
	if err == nil {
		return group, true, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return model.DispatchGroup{}, false, nil
	}
	return model.DispatchGroup{}, false, err
}

func latestHandover(ctx context.Context, tx pgx.Tx, groupID string) (model.Handover, error) {
	return readHandover(tx.QueryRow(ctx, "SELECT "+handoverFields+`
		FROM group_handovers WHERE group_id=$1 ORDER BY version DESC LIMIT 1`, groupID))
}

func insertHandover(ctx context.Context, tx pgx.Tx, groupID string, version int64, in model.HandoverInput) (model.Handover, error) {
	return readHandover(tx.QueryRow(ctx, `INSERT INTO group_handovers
		(group_id, version, from_issuer, to_issuer, operator_name, reason, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING `+handoverFields,
		groupID, version, in.From, in.To, in.Operator, in.Reason, in.IdempotencyKey))
}

// checkIssuerFree refuses to bind an issuer that already anchors another
// group or appears in another group's handover chain, keeping independent
// dispatch channels strictly separate.
func checkIssuerFree(ctx context.Context, tx pgx.Tx, issuer, excludeGroup string) error {
	var activeCount int64
	if err := tx.QueryRow(ctx,
		"SELECT count(*) FROM dispatch_groups WHERE active_issuer=$1 AND id<>$2", issuer, excludeGroup).
		Scan(&activeCount); err != nil {
		return err
	}
	if activeCount > 0 {
		return model.Fail("issuer_bound", fmt.Sprintf("issuer %q already holds another dispatch group", issuer))
	}
	var chainCount int64
	if err := tx.QueryRow(ctx,
		"SELECT count(*) FROM group_handovers WHERE (from_issuer=$1 OR to_issuer=$1) AND group_id<>$2",
		issuer, excludeGroup).Scan(&chainCount); err != nil {
		return err
	}
	if chainCount > 0 {
		return model.Fail("issuer_bound", fmt.Sprintf("issuer %q belongs to another dispatch group chain", issuer))
	}
	return nil
}

// rebindChain moves every command admitted under any incarnation of the group
// into the stable group namespace. The original issuer column is never
// rewritten, so the original identity stays visible on every command.
func rebindChain(ctx context.Context, tx pgx.Tx, groupID string) error {
	_, err := tx.Exec(ctx, `UPDATE commands c SET group_id=$1, updated_at=clock_timestamp()
		WHERE c.group_id <> $1 AND c.issuer IN (
			SELECT active_issuer FROM dispatch_groups WHERE id=$1
			UNION
			SELECT from_issuer FROM group_handovers WHERE group_id=$1
			UNION
			SELECT to_issuer FROM group_handovers WHERE group_id=$1)`, groupID)
	return err
}

// resolveAuthority maps a presented issuer to its canonical request namespace
// and its current authority role. A bound issuer's namespace is the group id;
// an unbound issuer is an independent channel whose namespace is itself.
func resolveAuthority(ctx context.Context, tx pgx.Tx, issuer string) (namespace, role string, err error) {
	var groupID string
	err = tx.QueryRow(ctx, "SELECT id FROM dispatch_groups WHERE active_issuer=$1", issuer).Scan(&groupID)
	if err == nil {
		return groupID, model.AuthorityActive, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", "", err
	}
	err = tx.QueryRow(ctx, `SELECT group_id FROM group_handovers
		WHERE from_issuer=$1 OR to_issuer=$1 ORDER BY version DESC LIMIT 1`, issuer).Scan(&groupID)
	if err == nil {
		return groupID, model.AuthoritySuperseded, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", "", err
	}
	return issuer, model.AuthorityIndependent, nil
}

// resolveSubmitNamespace resolves the request namespace for a submission.
// Issuer binding from a handover is the primary mechanism; an optional
// explicit group field is honored when it agrees with the binding or names
// a group the presented issuer belongs to.
func resolveSubmitNamespace(ctx context.Context, tx pgx.Tx, in model.Submit) (namespace, role string, err error) {
	issuerNS, issuerRole, err := resolveAuthority(ctx, tx, in.Issuer)
	if err != nil {
		return "", "", err
	}
	explicit := in.RequestGroup()
	if explicit == "" || explicit == issuerNS {
		return issuerNS, issuerRole, nil
	}
	var active string
	err = tx.QueryRow(ctx, "SELECT active_issuer FROM dispatch_groups WHERE id=$1", explicit).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		// The explicit label names no registered group. A bound issuer must use
		// its handover group; an unbound issuer may use the label as an
		// independent channel namespace.
		if issuerRole != model.AuthorityIndependent {
			return "", "", model.Fail("forbidden", fmt.Sprintf(
				"issuer %q is bound to group %q and cannot submit under %q", in.Issuer, issuerNS, explicit))
		}
		return explicit, model.AuthorityIndependent, nil
	}
	if err != nil {
		return "", "", err
	}
	if active == in.Issuer {
		return explicit, model.AuthorityActive, nil
	}
	var member int64
	if e := tx.QueryRow(ctx,
		"SELECT count(*) FROM group_handovers WHERE group_id=$1 AND (from_issuer=$2 OR to_issuer=$2)",
		explicit, in.Issuer).Scan(&member); e != nil {
		return "", "", e
	}
	if member > 0 {
		return explicit, model.AuthoritySuperseded, nil
	}
	return "", "", model.Fail("forbidden", fmt.Sprintf(
		"issuer %q is not authorized for dispatch group %q", in.Issuer, explicit))
}

// findGroupCommand finds the original command for a group request key across
// every incarnation in the handover chain, preferring the earliest admission.
func findGroupCommand(ctx context.Context, tx pgx.Tx, groupID, key string) (commandRow, error) {
	row := tx.QueryRow(ctx, `SELECT `+fields+` FROM commands c
		WHERE c.request_key=$2 AND (c.group_id=$1 OR c.issuer IN (
			SELECT active_issuer FROM dispatch_groups WHERE id=$1
			UNION
			SELECT from_issuer FROM group_handovers WHERE group_id=$1
			UNION
			SELECT to_issuer FROM group_handovers WHERE group_id=$1))
		ORDER BY c.created_at ASC, c.device_order ASC LIMIT 1`, groupID, key)
	return readCommand(row)
}

// issuerHoldsGroupAuthority reports whether issuer is the current active seat
// of the group that owns a command's namespace.
func issuerHoldsGroupAuthority(ctx context.Context, tx pgx.Tx, groupID, issuer string) (bool, error) {
	if groupID == "" {
		return false, nil
	}
	var active string
	err := tx.QueryRow(ctx, "SELECT active_issuer FROM dispatch_groups WHERE id=$1", groupID).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return active == issuer, nil
}
