CREATE TABLE IF NOT EXISTS jobs (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue            text        NOT NULL,
    kind             text        NOT NULL,
    payload          jsonb       NOT NULL DEFAULT '{}',
    state            text        NOT NULL DEFAULT 'ready'
                     CHECK (state IN ('ready', 'running', 'succeeded', 'dead')),
    priority         smallint    NOT NULL DEFAULT 0,
    run_at           timestamptz NOT NULL DEFAULT now(),
    attempt          int         NOT NULL DEFAULT 0,
    max_attempts     int         NOT NULL CHECK (max_attempts > 0),
    -- Incremented on every claim and never reset: the fencing token.
    lease_token      bigint      NOT NULL DEFAULT 0,
    lease_expires_at timestamptz,
    worker_id        text,
    unique_key       text,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz
);

CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (queue, priority DESC, run_at, id)
    WHERE state = 'ready';
CREATE INDEX IF NOT EXISTS jobs_leases ON jobs (lease_expires_at)
    WHERE state = 'running';
CREATE INDEX IF NOT EXISTS jobs_dead ON jobs (queue, id) WHERE state = 'dead';
CREATE UNIQUE INDEX IF NOT EXISTS jobs_unique_live ON jobs (queue, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('ready', 'running');
