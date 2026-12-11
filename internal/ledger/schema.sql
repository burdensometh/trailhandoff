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

-- A dispatch group is the stable identity that holds one duty crew's
-- dispatch authority. The active issuer is the operator/seat currently
-- allowed to submit new work under the group's request namespace.
CREATE TABLE IF NOT EXISTS dispatch_groups (
    id text PRIMARY KEY,
    active_issuer text NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    operator_name text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (active_issuer ~ '^[a-z0-9][a-z0-9._-]{0,63}$')
);
-- One duty seat can hold the active authority of at most one dispatch group;
-- handover-chain membership is additionally checked by the ledger transaction.
CREATE UNIQUE INDEX IF NOT EXISTS dispatch_groups_active_issuer_idx
    ON dispatch_groups (active_issuer);

-- Every explicit authority handover is an immutable ledger row. The version
-- is the group revision at which the transfer took effect. Repeating the
-- same handover (a retried HTTP call or a restart replay) returns the same
-- row instead of advancing the boundary again.
CREATE TABLE IF NOT EXISTS group_handovers (
    group_id text NOT NULL REFERENCES dispatch_groups(id),
    version bigint NOT NULL CHECK (version > 0),
    from_issuer text NOT NULL,
    to_issuer text NOT NULL,
    operator_name text NOT NULL,
    reason text NOT NULL DEFAULT '',
    idempotency_key text NOT NULL DEFAULT '',
    handed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (group_id, version),
    CHECK (from_issuer <> to_issuer),
    CHECK (char_length(reason) <= 256)
);
CREATE UNIQUE INDEX IF NOT EXISTS group_handovers_idem_idx
    ON group_handovers (group_id, idempotency_key) WHERE idempotency_key <> '';
CREATE INDEX IF NOT EXISTS group_handovers_chain_idx
    ON group_handovers (group_id, version);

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
    group_id text NOT NULL,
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
-- Upgrade a baseline ledger that predates dispatch groups.
ALTER TABLE commands ADD COLUMN IF NOT EXISTS group_id text;
UPDATE commands SET group_id = issuer WHERE group_id IS NULL OR group_id = '';
ALTER TABLE commands ALTER COLUMN group_id SET NOT NULL;
CREATE INDEX IF NOT EXISTS commands_group_key_idx ON commands (group_id, request_key);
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
