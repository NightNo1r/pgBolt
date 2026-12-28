-- Production features schema evolution: cancel reasons, headers, W3C trace context,
-- unique cooldowns, recurring pause audit columns, extended continuation codes, and HOT fillfactors.

ALTER TABLE {schema}.queue
    ADD COLUMN cancel_reason   text,
    ADD COLUMN headers         jsonb,
    ADD COLUMN trace_state     text,
    ADD COLUMN baggage         text,
    ADD COLUMN unique_cooldown interval;
ALTER TABLE {schema}.queue SET (fillfactor = 80);

DROP INDEX {schema}.queue_await_jobs;
CREATE INDEX queue_await_jobs ON {schema}.queue (parent_id) WHERE await_condition IN (1, 2, 6, 7);

ALTER TABLE {schema}.jobs
    ADD COLUMN headers     jsonb,
    ADD COLUMN trace_state text,
    ADD COLUMN baggage     text;

DROP INDEX {schema}.jobs_parent;
CREATE INDEX jobs_parent ON {schema}.jobs (parent_id, id) WHERE continuation IN (1, 2, 3, 4, 6, 7, 8, 9);

ALTER TABLE {schema}.servers SET (fillfactor = 70);
ALTER TABLE {schema}.maintenance_tasks SET (fillfactor = 70);

ALTER TABLE {schema}.recurring_jobs
    ADD COLUMN paused_at timestamptz,
    ADD COLUMN paused_by text;
ALTER TABLE {schema}.recurring_jobs SET (fillfactor = 70);

DROP INDEX {schema}.batches_await_jobs;
CREATE INDEX batches_await_jobs ON {schema}.batches (parent_id) WHERE state = 1 AND condition IN (1, 2, 6, 7);

ALTER TABLE {schema}.queue_stats SET (fillfactor = 70);

-- Suppresses re-enqueue by unique_key after job completion; only read/written when UniqueCooldown is set.
CREATE TABLE {schema}.unique_cooldowns (
    unique_key text        PRIMARY KEY,
    expires_at timestamptz NOT NULL
);
CREATE INDEX unique_cooldowns_expires ON {schema}.unique_cooldowns (expires_at);

-- Extend read_jobs to return headers, trace_state, and baggage while preserving VOLATILE partition pruning.
DROP FUNCTION {schema}.read_jobs(uuid[]);
CREATE FUNCTION {schema}.read_jobs(uuid[])
RETURNS TABLE (id uuid, type text, args jsonb, max_attempts integer, retry_delays integer[],
               parent_id uuid, batch_id uuid, trace_parent text, recurring_id text,
               scheduled_at timestamptz, continuation smallint,
               headers jsonb, trace_state text, baggage text)
LANGUAGE plpgsql VOLATILE STRICT ROWS 32 AS $$
BEGIN
    RETURN QUERY EXECUTE
        'SELECT id, type, args, max_attempts, retry_delays, parent_id, batch_id, trace_parent,
                recurring_id, scheduled_at, continuation, headers, trace_state, baggage
         FROM {schema}.jobs AS leased_jobs WHERE id = ANY($1)'
        USING $1;
END;
$$;
