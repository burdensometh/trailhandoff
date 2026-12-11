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
    selector_classes jsonb,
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

-- Upgrade path for volumes created before combined multi-class selectors:
-- the original class/through_sequence columns keep the first ceiling as a
-- legacy mirror while selector_classes holds the complete ordered limit list
-- for combined cleanups (NULL for the original single-class form).
ALTER TABLE commands ADD COLUMN IF NOT EXISTS selector_classes jsonb;
