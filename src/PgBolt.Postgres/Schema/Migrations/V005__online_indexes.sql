-- pgbolt: no-transaction
-- Online-safe index evolution: CONCURRENTLY avoids write-blocking SHARE locks on live tables.

-- Drop stale INVALID indexes left by a previously aborted CONCURRENTLY build so retries never rename an invalid index.
DO $$
DECLARE
    rec record;
BEGIN
    FOR rec IN
        SELECT n.nspname, c.relname
        FROM pg_index x
        JOIN pg_class c ON c.oid = x.indexrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = '{schema}'
          AND c.relkind = 'i'
          AND NOT x.indisvalid
          AND c.relname IN ('queue_await_jobs_v2', 'batches_await_jobs_v2', 'batches_deadline')
    LOOP
        EXECUTE format('DROP INDEX IF EXISTS %I.%I', rec.nspname, rec.relname);
    END LOOP;
END $$;

CREATE INDEX CONCURRENTLY IF NOT EXISTS queue_await_jobs_v2 ON {schema}.queue (parent_id) WHERE await_condition IN (1, 2, 6, 7);
DROP INDEX CONCURRENTLY IF EXISTS {schema}.queue_await_jobs;
ALTER INDEX {schema}.queue_await_jobs_v2 RENAME TO queue_await_jobs;

CREATE INDEX CONCURRENTLY IF NOT EXISTS batches_await_jobs_v2 ON {schema}.batches (parent_id) WHERE state = 1 AND condition IN (1, 2, 6, 7);
DROP INDEX CONCURRENTLY IF EXISTS {schema}.batches_await_jobs;
ALTER INDEX {schema}.batches_await_jobs_v2 RENAME TO batches_await_jobs;

CREATE INDEX CONCURRENTLY IF NOT EXISTS batches_deadline ON {schema}.batches (deadline_at) WHERE deadline_at IS NOT NULL AND state <> 2;

-- PG 17 forbids CREATE INDEX CONCURRENTLY on partitioned parents.
-- MigrationRunner creates child indexes concurrently and attaches them before the fallback DO block runs.
CREATE INDEX IF NOT EXISTS jobs_parent_v2 ON ONLY {schema}.jobs (parent_id, id) WHERE continuation IN (1, 2, 3, 4, 6, 7, 8, 9);

-- Fallback for manual psql script application: attach any partitions not yet attached by MigrationRunner so jobs_parent_v2 is valid.
-- When run via MigrationRunner, all partitions are already attached concurrently and this loop executes 0 iterations.
DO $$
DECLARE
    rec record;
    idx_name text;
    idx_valid boolean;
BEGIN
    FOR rec IN
        SELECT pn.nspname, pc.relname
        FROM pg_inherits i
        JOIN pg_class pc ON pc.oid = i.inhrelid
        JOIN pg_namespace pn ON pn.oid = pc.relnamespace
        WHERE i.inhparent = to_regclass('{schema}.jobs')
          AND NOT EXISTS (
              SELECT 1 FROM pg_index x
              JOIN pg_inherits pi ON pi.inhrelid = x.indexrelid
              WHERE x.indrelid = pc.oid
                AND pi.inhparent = to_regclass('{schema}.jobs_parent_v2')
                AND x.indisvalid
          )
        ORDER BY pc.relname
    LOOP
        idx_name := rec.relname || '_parent_v2';
        SELECT x.indisvalid INTO idx_valid
        FROM pg_index x
        JOIN pg_class c ON c.oid = x.indexrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = rec.nspname AND c.relname = idx_name;

        IF idx_valid IS FALSE THEN
            EXECUTE format('DROP INDEX IF EXISTS %I.%I', rec.nspname, idx_name);
        END IF;

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS %I ON %I.%I (parent_id, id) WHERE continuation IN (1, 2, 3, 4, 6, 7, 8, 9)',
            idx_name, rec.nspname, rec.relname);
        EXECUTE format(
            'ALTER INDEX {schema}.jobs_parent_v2 ATTACH PARTITION %I.%I',
            rec.nspname, idx_name);
    END LOOP;
END $$;

DROP INDEX IF EXISTS {schema}.jobs_parent;
ALTER INDEX {schema}.jobs_parent_v2 RENAME TO jobs_parent;
