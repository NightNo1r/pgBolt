-- pgbolt: no-transaction
-- Online-safe partial index on queue.deadline_at for job-only workflow timeouts.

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
          AND c.relname = 'queue_deadline'
    LOOP
        EXECUTE format('DROP INDEX IF EXISTS %I.%I', rec.nspname, rec.relname);
    END LOOP;
END $$;

CREATE INDEX CONCURRENTLY IF NOT EXISTS queue_deadline ON {schema}.queue (deadline_at) WHERE deadline_at IS NOT NULL;
