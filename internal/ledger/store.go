package ledger

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"trailhandoff/internal/model"
)

//go:embed schema.sql
var schema string

type Store struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse PostgreSQL configuration: %w", err)
	}
	config.MaxConns = 20
	config.MaxConnIdleTime = 2 * time.Minute
	config.ConnConfig.RuntimeParams["application_name"] = "trailhandoff"
	config.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	store := &Store{pool: pool}
	if err := store.initialize(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) initialize(ctx context.Context) error {
	return transact(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(155017)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, schema); err != nil {
			return fmt.Errorf("initialize trailhandoff schema: %w", err)
		}
		return nil
	})
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Ready(ctx context.Context) error { return s.pool.Ping(ctx) }

func transact(ctx context.Context, pool *pgxpool.Pool, options pgx.TxOptions, fn func(pgx.Tx) error) error {
	tx, err := pool.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type scanner interface {
	Scan(dest ...any) error
}

const fields = `id, device_id, lane_id, issuer, request_key, class, through_sequence, device_order, state,
	COALESCE(token,''), COALESCE(grant_owner,''), COALESCE(grant_epoch,0), COALESCE(disposition,''), issued_at,
	receipt, created_at, updated_at, fingerprint, COALESCE(selector_classes,'[]'::jsonb)`

type commandRow struct {
	Command     model.Command
	Token       string
	Fingerprint string
}

func readCommand(row scanner) (commandRow, error) {
	var found commandRow
	c := &found.Command
	var grant model.GrantSummary
	var timeValue *time.Time
	var raw []byte
	var limitsRaw []byte
	var primaryClass string
	var primaryThrough int64
	err := row.Scan(&c.ID, &c.DeviceID, &c.LaneID, &c.Issuer, &c.Key, &primaryClass, &primaryThrough,
		&c.Order, &c.Status, &found.Token, &grant.Owner, &grant.Epoch, &grant.Disposition, &timeValue,
		&raw, &c.CreatedAt, &c.UpdatedAt, &found.Fingerprint, &limitsRaw)
	if err != nil {
		return found, err
	}
	if len(limitsRaw) > 0 && string(limitsRaw) != "[]" && string(limitsRaw) != "null" {
		var limits []model.ClassLimit
		if err := json.Unmarshal(limitsRaw, &limits); err != nil {
			return found, fmt.Errorf("stored selector limits %s: %w", c.ID, err)
		}
		c.Selector.Classes = limits
	} else {
		c.Selector.Class = primaryClass
		c.Selector.Through = primaryThrough
	}
	if timeValue != nil {
		grant.IssuedAt = timeValue.UTC()
		c.Grant = &grant
	}
	if raw != nil {
		var receipt model.Receipt
		if err := json.Unmarshal(raw, &receipt); err != nil {
			return found, fmt.Errorf("stored receipt %s: %w", c.ID, err)
		}
		c.Receipt = &receipt
	}
	return found, nil
}

func (r commandRow) Grant(simulator string) model.Grant {
	c := r.Command
	return model.Grant{
		CommandID: c.ID, Token: r.Token, DeviceID: c.DeviceID, Simulator: simulator,
		Order: c.Order, Selector: c.Selector, GrantSummary: *c.Grant,
	}
}

func readLane(row scanner) (model.Lane, error) {
	var lane model.Lane
	err := row.Scan(&lane.ID, &lane.Owner, &lane.Epoch, &lane.ChangedAt)
	return lane, err
}

func readDevice(row scanner) (model.Device, error) {
	var device model.Device
	err := row.Scan(&device.ID, &device.LaneID, &device.Simulator, &device.Admitted, &device.Completed)
	return device, err
}

func missing(err error, subject string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Fail("not_found", subject+" not found")
	}
	return err
}

func foreignKey(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}

func note(ctx context.Context, tx pgx.Tx, id, kind, actor, owner string, epoch int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO history (command_id, kind, actor, owner, epoch)
		VALUES ($1, $2, $3, NULLIF($4,''), NULLIF($5::bigint,0))`, id, kind, actor, owner, epoch)
	return err
}
