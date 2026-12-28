-- Production features schema evolution: cancel reasons, job headers, W3C trace context,
-- unique cooldowns, workflow deadline, recurring pause audit columns, and HOT fillfactors.

ALTER TABLE {schema}.queue
    ADD COLUMN cancel_reason   text,
    ADD COLUMN unique_cooldown interval;

ALTER TABLE {schema}.jobs
    ADD COLUMN headers     jsonb,
    ADD COLUMN trace_state text,
    ADD COLUMN baggage     text;

ALTER TABLE {schema}.servers SET (fillfactor = 70);
ALTER TABLE {schema}.maintenance_tasks SET (fillfactor = 70);

ALTER TABLE {schema}.recurring_jobs
    ADD COLUMN paused_at timestamptz,
    ADD COLUMN paused_by text;
ALTER TABLE {schema}.recurring_jobs SET (fillfactor = 70);

ALTER TABLE {schema}.batches
    ADD COLUMN cancel_reason text,
    ADD COLUMN deadline_at   timestamptz;
ALTER TABLE {schema}.batches SET (fillfactor = 80);

ALTER TABLE {schema}.stats_minutes SET (fillfactor = 80);
ALTER TABLE {schema}.queue_stats SET (fillfactor = 70);

-- Suppresses re-enqueue by unique_key after job completion; only read/written when UniqueCooldown is set.
CREATE TABLE {schema}.unique_cooldowns (
    unique_key text        PRIMARY KEY,
    expires_at timestamptz NOT NULL
);
CREATE INDEX unique_cooldowns_expires ON {schema}.unique_cooldowns (expires_at);

-- Keep V003's read_jobs(uuid[]) intact for rolling deploys; add read_jobs_v2 with extra columns.
CREATE FUNCTION {schema}.read_jobs_v2(uuid[])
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
