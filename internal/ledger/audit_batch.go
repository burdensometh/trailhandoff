package ledger

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"trailhandoff/internal/model"
)

// AuditBatchReceiptRecord is one frozen physical receipt tagged with the
// capture segment it belonged to.
type AuditBatchReceiptRecord struct {
	SegmentIndex int
	Receipt      model.Receipt
}

// AuditBatchSnapshot is the fully assembled immutable batch: the batch
// manifest, the frozen coordinator command rows, the fixed segment
// observations and every captured physical receipt.
type AuditBatchSnapshot struct {
	Batch    model.AuditBatch
	Commands []model.Command
	Segments []model.AuditSegment
	Receipts []AuditBatchReceiptRecord
}

const auditBatchFields = `id, device_id, simulator, operator_name, boundary_through, page_size, status,
	manifest_digest, command_count, evidence_count, issue_count, segment_count,
	captured_segments, unavailable_segments, recheck_count, created_at`

func readAuditBatch(row scanner) (model.AuditBatch, error) {
	var b model.AuditBatch
	err := row.Scan(&b.ID, &b.DeviceID, &b.Simulator, &b.Operator, &b.Through, &b.PageSize,
		&b.Status, &b.ManifestDigest, &b.CommandCount, &b.EvidenceCount, &b.IssueCount,
		&b.SegmentCount, &b.CapturedSegments, &b.UnavailableSegments, &b.RecheckCount, &b.CreatedAt)
	if err != nil {
		return b, err
	}
	b.Boundary = b.Through
	b.From = 1
	return b, nil
}

func readAuditSegment(row scanner) (model.AuditSegment, error) {
	var s model.AuditSegment
	var issuesRaw []byte
	var capturedAt time.Time
	err := row.Scan(&s.Index, &s.From, &s.To, &s.Status, &s.ObservedThrough, &s.Rows,
		&s.Digest, &s.Detail, &issuesRaw, &capturedAt)
	if err != nil {
		return s, err
	}
	s.CapturedAt = capturedAt.UTC()
	if len(issuesRaw) > 0 {
		if err := json.Unmarshal(issuesRaw, &s.Issues); err != nil {
			return s, fmt.Errorf("decode frozen segment issues: %w", err)
		}
	}
	if s.Issues == nil {
		s.Issues = []model.ReconcileIssue{}
	}
	return s, nil
}

// SaveAuditBatch persists a complete frozen batch and all of its snapshots in
// one transaction. The rows are never updated by later report arrivals.
func (s *Store) SaveAuditBatch(ctx context.Context, snap AuditBatchSnapshot) error {
	b := snap.Batch
	commands := append([]model.Command(nil), snap.Commands...)
	segments := append([]model.AuditSegment(nil), snap.Segments...)
	receipts := append([]AuditBatchReceiptRecord(nil), snap.Receipts...)
	return transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO audit_batches (
			id, device_id, simulator, operator_name, boundary_through, page_size, status,
			manifest_digest, command_count, evidence_count, issue_count, segment_count,
			captured_segments, unavailable_segments)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
			b.ID, b.DeviceID, b.Simulator, b.Operator, b.Through, b.PageSize, b.Status,
			b.ManifestDigest, b.CommandCount, b.EvidenceCount, b.IssueCount, b.SegmentCount,
			b.CapturedSegments, b.UnavailableSegments); err != nil {
			return err
		}
		for _, command := range commands {
			raw, err := json.Marshal(command)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx,
				"INSERT INTO audit_batch_commands (batch_id, device_order, command_json) VALUES ($1,$2,$3)",
				b.ID, command.Order, raw); err != nil {
				return err
			}
		}
		for _, segment := range segments {
			issues := segment.Issues
			if issues == nil {
				issues = []model.ReconcileIssue{}
			}
			rawIssues, err := json.Marshal(issues)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO audit_batch_segments (
				batch_id, segment_index, ord_from, ord_to, status, observed_through,
				receipt_count, segment_digest, detail, issues_json)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
				b.ID, segment.Index, segment.From, segment.To, segment.Status,
				segment.ObservedThrough, segment.Rows, segment.Digest, segment.Detail, rawIssues); err != nil {
				return err
			}
		}
		for _, record := range receipts {
			raw, err := json.Marshal(record.Receipt)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO audit_batch_receipts
				(batch_id, segment_index, device_order, receipt_json) VALUES ($1,$2,$3,$4)
				ON CONFLICT (batch_id, device_order) DO NOTHING`,
				b.ID, record.SegmentIndex, record.Receipt.Order, raw); err != nil {
				return err
			}
		}
		return nil
	})
}

// AuditBatch loads a batch manifest. When withSegments is set the fixed
// segment observations (including frozen issues) are reconstructed.
func (s *Store) AuditBatch(ctx context.Context, id string, withSegments bool) (model.AuditBatch, error) {
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return model.AuditBatch{}, err
	}
	var batch model.AuditBatch
	err := transact(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		row, err := readAuditBatch(tx.QueryRow(ctx,
			"SELECT "+auditBatchFields+" FROM audit_batches WHERE id=$1", id))
		if err != nil {
			return missing(err, "audit batch")
		}
		batch = row
		if !withSegments {
			return nil
		}
		rows, err := tx.Query(ctx, `SELECT segment_index, ord_from, ord_to, status, observed_through,
			receipt_count, segment_digest, detail, issues_json, captured_at
			FROM audit_batch_segments WHERE batch_id=$1 ORDER BY segment_index`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		batch.Segments = []model.AuditSegment{}
		for rows.Next() {
			segment, err := readAuditSegment(rows)
			if err != nil {
				return err
			}
			batch.Segments = append(batch.Segments, segment)
		}
		return rows.Err()
	})
	return batch, err
}

// AuditBatches pages batch manifests, optionally restricted to one device.
// Paging uses the immutable batch id keyset.
func (s *Store) AuditBatches(ctx context.Context, deviceID string, cursor model.Cursor, limit int) (model.Page[model.AuditBatch], error) {
	result := model.Page[model.AuditBatch]{Rows: make([]model.AuditBatch, 0, limit)}
	if deviceID != "" {
		if err := model.Name(deviceID, "device"); err != nil {
			return result, err
		}
	}
	err := transact(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+auditBatchFields+` FROM audit_batches
			WHERE ($1='' OR device_id=$1) AND id>$2 ORDER BY id LIMIT $3`,
			deviceID, cursor.Key, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			batch, err := readAuditBatch(rows)
			if err != nil {
				return err
			}
			if len(result.Rows) == limit {
				cursor.Key = result.Rows[limit-1].ID
				result.Next = cursor.Encode()
				break
			}
			result.Rows = append(result.Rows, batch)
		}
		return rows.Err()
	})
	return result, err
}

// AuditBatchCommands returns every frozen coordinator command of a batch in
// device order.
func (s *Store) AuditBatchCommands(ctx context.Context, id string) ([]model.Command, error) {
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx,
		"SELECT command_json FROM audit_batch_commands WHERE batch_id=$1 ORDER BY device_order", id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	commands := make([]model.Command, 0)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var command model.Command
		if err := json.Unmarshal(raw, &command); err != nil {
			return nil, fmt.Errorf("decode frozen command: %w", err)
		}
		commands = append(commands, command)
	}
	return commands, rows.Err()
}

// AuditBatchWindow loads the frozen commands, physical receipts and segment
// ranges intersecting one continuation window.
func (s *Store) AuditBatchWindow(ctx context.Context, id string, start, stop int64) (
	[]model.Command, map[int64]model.Receipt, []model.AuditSegment, error) {
	if err := model.Hex(id, 32, "audit batch id"); err != nil {
		return nil, nil, nil, err
	}
	commands := make([]model.Command, 0)
	receipts := make(map[int64]model.Receipt)
	segments := make([]model.AuditSegment, 0)
	err := transact(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		commandRows, err := tx.Query(ctx, `SELECT command_json FROM audit_batch_commands
			WHERE batch_id=$1 AND device_order>=$2 AND device_order<=$3 ORDER BY device_order`, id, start, stop)
		if err != nil {
			return err
		}
		defer commandRows.Close()
		for commandRows.Next() {
			var raw []byte
			if err := commandRows.Scan(&raw); err != nil {
				return err
			}
			var command model.Command
			if err := json.Unmarshal(raw, &command); err != nil {
				return fmt.Errorf("decode frozen command: %w", err)
			}
			commands = append(commands, command)
		}
		if err := commandRows.Err(); err != nil {
			return err
		}

		receiptRows, err := tx.Query(ctx, `SELECT device_order, receipt_json FROM audit_batch_receipts
			WHERE batch_id=$1 AND device_order>=$2 AND device_order<=$3`, id, start, stop)
		if err != nil {
			return err
		}
		defer receiptRows.Close()
		for receiptRows.Next() {
			var order int64
			var raw []byte
			if err := receiptRows.Scan(&order, &raw); err != nil {
				return err
			}
			var receipt model.Receipt
			if err := json.Unmarshal(raw, &receipt); err != nil {
				return fmt.Errorf("decode frozen receipt: %w", err)
			}
			receipts[order] = receipt
		}
		if err := receiptRows.Err(); err != nil {
			return err
		}

		segmentRows, err := tx.Query(ctx, `SELECT segment_index, ord_from, ord_to, status, observed_through,
			receipt_count, segment_digest, detail, issues_json, captured_at
			FROM audit_batch_segments
			WHERE batch_id=$1 AND ord_to>=$2 AND ord_from<=$3 ORDER BY segment_index`, id, start, stop)
		if err != nil {
			return err
		}
		defer segmentRows.Close()
		for segmentRows.Next() {
			segment, err := readAuditSegment(segmentRows)
			if err != nil {
				return err
			}
			segments = append(segments, segment)
		}
		return segmentRows.Err()
	})
	return commands, receipts, segments, err
}

// SaveAuditRecheck persists one immutable recovery round and its separately
// captured evidence. The original batch segments and pages are untouched.
func (s *Store) SaveAuditRecheck(ctx context.Context, round model.AuditRecheckRound,
	segments []model.AuditSegmentRecheck, receipts []AuditBatchReceiptRecord) (model.AuditRecheckRound, error) {
	segments = append([]model.AuditSegmentRecheck(nil), segments...)
	receipts = append([]AuditBatchReceiptRecord(nil), receipts...)
	err := transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		var roundIndex int
		if err := tx.QueryRow(ctx,
			"SELECT count(*) FROM audit_batch_rechecks WHERE batch_id=$1", round.BatchID).Scan(&roundIndex); err != nil {
			return err
		}
		roundIndex++
		round.Round = roundIndex
		var createdAt time.Time
		err := tx.QueryRow(ctx, `INSERT INTO audit_batch_rechecks
			(id, batch_id, round_index, status, issue_count, captured_count, unavailable_count)
			VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING created_at`,
			round.ID, round.BatchID, roundIndex, round.Status, round.IssueCount,
			round.Captured, round.Unavailable).Scan(&createdAt)
		if err != nil {
			return err
		}
		round.CreatedAt = createdAt.UTC()
		for _, segment := range segments {
			issues := segment.Issues
			if issues == nil {
				issues = []model.ReconcileIssue{}
			}
			rawIssues, err := json.Marshal(issues)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO audit_batch_recheck_segments (
				recheck_id, segment_index, ord_from, ord_to, status, recheckable,
				receipt_count, segment_digest, detail, issues_json)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
				round.ID, segment.Index, segment.From, segment.To, segment.Status,
				segment.Recheckable, segment.Rows, segment.Digest, segment.Detail, rawIssues); err != nil {
				return err
			}
		}
		for _, record := range receipts {
			raw, err := json.Marshal(record.Receipt)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO audit_batch_recheck_receipts
				(recheck_id, device_order, receipt_json) VALUES ($1,$2,$3)
				ON CONFLICT (recheck_id, device_order) DO NOTHING`,
				round.ID, record.Receipt.Order, raw); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx,
			"UPDATE audit_batches SET recheck_count=recheck_count+1 WHERE id=$1", round.BatchID)
		return err
	})
	if err != nil {
		return model.AuditRecheckRound{}, err
	}
	return round, nil
}

// AuditRechecks lists the recovery rounds of a batch, newest last by round.
func (s *Store) AuditRechecks(ctx context.Context, batchID string) ([]model.AuditRecheckRound, error) {
	if err := model.Hex(batchID, 32, "audit batch id"); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id, batch_id, round_index, status, issue_count,
		captured_count, unavailable_count, created_at
		FROM audit_batch_rechecks WHERE batch_id=$1 ORDER BY round_index`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rounds := make([]model.AuditRecheckRound, 0)
	for rows.Next() {
		var round model.AuditRecheckRound
		if err := rows.Scan(&round.ID, &round.BatchID, &round.Round, &round.Status,
			&round.IssueCount, &round.Captured, &round.Unavailable, &round.CreatedAt); err != nil {
			return nil, err
		}
		round.CreatedAt = round.CreatedAt.UTC()
		rounds = append(rounds, round)
	}
	return rounds, rows.Err()
}

// AuditRecheck loads one round with its per-segment report. The reference may
// be the round id (32 hex) or the one-based round number.
func (s *Store) AuditRecheck(ctx context.Context, batchID, reference string) (model.AuditRecheckRound, error) {
	if err := model.Hex(batchID, 32, "audit batch id"); err != nil {
		return model.AuditRecheckRound{}, err
	}
	var roundID string
	if model.Hex(reference, 32, "recheck id") == nil {
		roundID = reference
	} else {
		var roundIndex int64
		if _, err := fmt.Sscanf(reference, "%d", &roundIndex); err != nil || roundIndex < 1 {
			return model.AuditRecheckRound{}, model.Fail("invalid", "recheck reference must be a round id or number")
		}
		err := s.pool.QueryRow(ctx,
			"SELECT id FROM audit_batch_rechecks WHERE batch_id=$1 AND round_index=$2",
			batchID, roundIndex).Scan(&roundID)
		if err != nil {
			return model.AuditRecheckRound{}, missing(err, "audit recheck")
		}
	}
	var round model.AuditRecheckRound
	err := transact(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var createdAt time.Time
		err := tx.QueryRow(ctx, `SELECT id, batch_id, round_index, status, issue_count,
			captured_count, unavailable_count, created_at
			FROM audit_batch_rechecks WHERE id=$1 AND batch_id=$2`, roundID, batchID).Scan(
			&round.ID, &round.BatchID, &round.Round, &round.Status, &round.IssueCount,
			&round.Captured, &round.Unavailable, &createdAt)
		if err != nil {
			return missing(err, "audit recheck")
		}
		round.CreatedAt = createdAt.UTC()
		rows, err := tx.Query(ctx, `SELECT segment_index, ord_from, ord_to, status, recheckable,
			receipt_count, segment_digest, detail, issues_json
			FROM audit_batch_recheck_segments WHERE recheck_id=$1 ORDER BY segment_index`, roundID)
		if err != nil {
			return err
		}
		defer rows.Close()
		round.Segments = []model.AuditSegmentRecheck{}
		round.Issues = []model.ReconcileIssue{}
		for rows.Next() {
			var segment model.AuditSegmentRecheck
			var issuesRaw []byte
			if err := rows.Scan(&segment.Index, &segment.From, &segment.To, &segment.Status,
				&segment.Recheckable, &segment.Rows, &segment.Digest, &segment.Detail, &issuesRaw); err != nil {
				return err
			}
			if len(issuesRaw) > 0 {
				if err := json.Unmarshal(issuesRaw, &segment.Issues); err != nil {
					return fmt.Errorf("decode recheck issues: %w", err)
				}
			}
			if segment.Issues == nil {
				segment.Issues = []model.ReconcileIssue{}
			}
			round.Issues = append(round.Issues, segment.Issues...)
			round.Segments = append(round.Segments, segment)
		}
		return rows.Err()
	})
	return round, err
}
