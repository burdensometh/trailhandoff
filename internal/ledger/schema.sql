CREATE TABLE IF NOT EXISTS lanes (
    id text PRIMARY KEY,
    owner text NOT NULL CHECK (owner IN ('legacy', 'modern')),
    epoch bigint NOT NULL CHECK (epoch > 0),
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS movements (
    lane_id text NOT NULL REFERENCES lanes(id),
    epoch bigint NOT NULL,
    old_owner text NOT NULL,
    new_owner text NOT NULL,
    operator_name text NOT NULL,
    moved_at timestamptz NOT NULL,
    PRIMARY KEY (lane_id, epoch)
);

CREATE TABLE IF NOT EXISTS devices (
    id text PRIMARY KEY,
    lane_id text NOT NULL REFERENCES lanes(id),
    simulator text NOT NULL,
    admitted bigint NOT NULL DEFAULT 0,
    completed bigint NOT NULL DEFAULT 0,
    CHECK (completed >= 0 AND completed <= admitted)
);
CREATE INDEX IF NOT EXISTS devices_lane_idx ON devices (lane_id, id);

CREATE TABLE IF NOT EXISTS commands (
    id text PRIMARY KEY,
    device_id text NOT NULL REFERENCES devices(id),
    lane_id text NOT NULL REFERENCES lanes(id),
    issuer text NOT NULL,
    request_key text NOT NULL,
    fingerprint text NOT NULL,
    class text NOT NULL,
    through_sequence bigint NOT NULL CHECK (through_sequence > 0),
    device_order bigint NOT NULL CHECK (device_order > 0),
    state text NOT NULL CHECK (state IN ('queued','revoke_pending','granted','applied','cancelled')),
    token text UNIQUE,
    grant_owner text,
    grant_epoch bigint,
    disposition text,
    issued_at timestamptz,
    receipt jsonb,
    emit_epoch bigint NOT NULL DEFAULT 0,
    next_emit timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (issuer, request_key),
    UNIQUE (device_id, device_order),
    CHECK ((token IS NULL AND grant_owner IS NULL AND grant_epoch IS NULL
            AND disposition IS NULL AND issued_at IS NULL AND state IN ('queued','revoke_pending'))
        OR (token IS NOT NULL AND grant_owner IN ('legacy','modern') AND grant_epoch > 0
            AND disposition IN ('cleanup','cancel') AND issued_at IS NOT NULL
            AND state IN ('granted','applied','cancelled'))),
    CHECK ((receipt IS NOT NULL) = (state IN ('applied','cancelled')))
);
CREATE INDEX IF NOT EXISTS commands_lane_state_idx ON commands (lane_id, state);
CREATE INDEX IF NOT EXISTS commands_active_idx ON commands (next_emit, device_id, device_order)
    WHERE state IN ('queued','revoke_pending','granted');

CREATE TABLE IF NOT EXISTS history (
    idx bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    command_id text NOT NULL REFERENCES commands(id),
    kind text NOT NULL CHECK (kind IN ('submitted','revoke_requested','granted','applied','cancelled')),
    actor text NOT NULL,
    owner text,
    epoch bigint,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS history_command_idx ON history (command_id, idx);

-- Frozen reconciliation batches pin the coordinator command records and the
-- physical device evidence of one device to a fixed order boundary. Pages are
-- served from these immutable rows, so a late report cannot change a resume
-- position's differences. Evidence segments that fail while the terminal is
-- offline stay recorded as unavailable; recovery is reported through separate
-- recheck rounds and never written back into the frozen batch.
CREATE TABLE IF NOT EXISTS audit_batches (
    id text PRIMARY KEY,
    device_id text NOT NULL REFERENCES devices(id),
    simulator text NOT NULL,
    operator_name text NOT NULL DEFAULT '',
    boundary_through bigint NOT NULL CHECK (boundary_through >= 0),
    page_size integer NOT NULL CHECK (page_size BETWEEN 1 AND 200),
    status text NOT NULL CHECK (status IN ('complete', 'partial')),
    manifest_digest text NOT NULL,
    command_count integer NOT NULL DEFAULT 0 CHECK (command_count >= 0),
    evidence_count integer NOT NULL DEFAULT 0 CHECK (evidence_count >= 0),
    issue_count integer NOT NULL DEFAULT 0 CHECK (issue_count >= 0),
    segment_count integer NOT NULL DEFAULT 0 CHECK (segment_count >= 0),
    captured_segments integer NOT NULL DEFAULT 0 CHECK (captured_segments >= 0),
    unavailable_segments integer NOT NULL DEFAULT 0 CHECK (unavailable_segments >= 0),
    recheck_count integer NOT NULL DEFAULT 0 CHECK (recheck_count >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS audit_batches_device_idx ON audit_batches (device_id, created_at, id);

CREATE TABLE IF NOT EXISTS audit_batch_commands (
    batch_id text NOT NULL REFERENCES audit_batches(id) ON DELETE CASCADE,
    device_order bigint NOT NULL CHECK (device_order > 0),
    command_json jsonb NOT NULL,
    PRIMARY KEY (batch_id, device_order)
);

CREATE TABLE IF NOT EXISTS audit_batch_segments (
    batch_id text NOT NULL REFERENCES audit_batches(id) ON DELETE CASCADE,
    segment_index integer NOT NULL CHECK (segment_index > 0),
    ord_from bigint NOT NULL CHECK (ord_from > 0),
    ord_to bigint NOT NULL CHECK (ord_to >= ord_from),
    status text NOT NULL CHECK (status IN ('captured', 'unavailable')),
    observed_through bigint NOT NULL DEFAULT 0 CHECK (observed_through >= 0),
    receipt_count integer NOT NULL DEFAULT 0 CHECK (receipt_count >= 0),
    segment_digest text NOT NULL DEFAULT '',
    detail text NOT NULL DEFAULT '',
    issues_json jsonb NOT NULL DEFAULT '[]',
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (batch_id, segment_index)
);
CREATE INDEX IF NOT EXISTS audit_batch_segments_range_idx
    ON audit_batch_segments (batch_id, ord_from, ord_to);

CREATE TABLE IF NOT EXISTS audit_batch_receipts (
    batch_id text NOT NULL REFERENCES audit_batches(id) ON DELETE CASCADE,
    segment_index integer NOT NULL,
    device_order bigint NOT NULL CHECK (device_order > 0),
    receipt_json jsonb NOT NULL,
    PRIMARY KEY (batch_id, device_order)
);

CREATE TABLE IF NOT EXISTS audit_batch_rechecks (
    id text PRIMARY KEY,
    batch_id text NOT NULL REFERENCES audit_batches(id) ON DELETE CASCADE,
    round_index integer NOT NULL CHECK (round_index > 0),
    status text NOT NULL CHECK (status IN ('complete', 'partial')),
    issue_count integer NOT NULL DEFAULT 0 CHECK (issue_count >= 0),
    captured_count integer NOT NULL DEFAULT 0 CHECK (captured_count >= 0),
    unavailable_count integer NOT NULL DEFAULT 0 CHECK (unavailable_count >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (batch_id, round_index)
);
CREATE INDEX IF NOT EXISTS audit_batch_rechecks_batch_idx ON audit_batch_rechecks (batch_id, round_index);

CREATE TABLE IF NOT EXISTS audit_batch_recheck_segments (
    recheck_id text NOT NULL REFERENCES audit_batch_rechecks(id) ON DELETE CASCADE,
    segment_index integer NOT NULL CHECK (segment_index > 0),
    ord_from bigint NOT NULL CHECK (ord_from > 0),
    ord_to bigint NOT NULL CHECK (ord_to >= ord_from),
    status text NOT NULL CHECK (status IN ('captured', 'unavailable')),
    recheckable boolean NOT NULL,
    receipt_count integer NOT NULL DEFAULT 0 CHECK (receipt_count >= 0),
    segment_digest text NOT NULL DEFAULT '',
    detail text NOT NULL DEFAULT '',
    issues_json jsonb NOT NULL DEFAULT '[]',
    PRIMARY KEY (recheck_id, segment_index)
);

CREATE TABLE IF NOT EXISTS audit_batch_recheck_receipts (
    recheck_id text NOT NULL REFERENCES audit_batch_rechecks(id) ON DELETE CASCADE,
    device_order bigint NOT NULL CHECK (device_order > 0),
    receipt_json jsonb NOT NULL,
    PRIMARY KEY (recheck_id, device_order)
);
