-- Enterprise production schema evolution: queue pause/rate limit, job progress/checkpoint,
-- job deadlines, unique cooldown trigger, audit log, and read_jobs_v3.

ALTER TABLE {schema}.queue_settings
    ADD COLUMN paused              boolean NOT NULL DEFAULT false,
    ADD COLUMN max_jobs_per_second double precision,
    ADD CONSTRAINT queue_settings_rate_check CHECK (max_jobs_per_second IS NULL OR max_jobs_per_second > 0);

-- Cluster-wide token bucket per rate-limited queue. Updated atomically inside DequeueLimited.
CREATE TABLE {schema}.queue_rate_limits (
    queue      text             PRIMARY KEY,
    tokens     double precision NOT NULL,
    updated_at timestamptz      NOT NULL
) WITH (fillfactor = 70);

-- Non-indexed mutable columns preserve the 100% HOT update contract on jobs.
ALTER TABLE {schema}.jobs
    ADD COLUMN progress         smallint,
    ADD COLUMN progress_message text,
    ADD COLUMN checkpoint       jsonb;

ALTER TABLE {schema}.queue
    ADD COLUMN deadline_at             timestamptz,
    ADD COLUMN unique_cooldown_trigger smallint NOT NULL DEFAULT 0;

CREATE TABLE {schema}.audit_log (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at          timestamptz NOT NULL DEFAULT now(),
    actor       text        NOT NULL,
    action      text        NOT NULL,
    target_type text        NOT NULL,
    target_id   text,
    client_ip   text,
    trace_id    text,
    details     text
);
CREATE INDEX audit_log_at ON {schema}.audit_log (at DESC);

-- Keep V003's read_jobs and V004's read_jobs_v2 intact for rolling deploys; add read_jobs_v3 with checkpoint.
CREATE FUNCTION {schema}.read_jobs_v3(uuid[])
RETURNS TABLE (id uuid, type text, args jsonb, max_attempts integer, retry_delays integer[],
               parent_id uuid, batch_id uuid, trace_parent text, recurring_id text,
               scheduled_at timestamptz, continuation smallint,
               headers jsonb, trace_state text, baggage text, checkpoint jsonb)
LANGUAGE plpgsql VOLATILE STRICT ROWS 32 AS $$
BEGIN
    RETURN QUERY EXECUTE
        'SELECT id, type, args, max_attempts, retry_delays, parent_id, batch_id, trace_parent,
                recurring_id, scheduled_at, continuation, headers, trace_state, baggage, checkpoint
         FROM {schema}.jobs AS leased_jobs WHERE id = ANY($1)'
        USING $1;
END;
$$;
