using System.Data;
using Npgsql;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string AckTemplate = """
        WITH l AS MATERIALIZED (
            SELECT job_id FROM {schema}.queue
            WHERE job_id = ANY(@ids) AND lease_id = ANY(@lease_ids)
            ORDER BY job_id
            FOR UPDATE
        ),
        d AS (
            DELETE FROM {schema}.queue q USING l
            WHERE q.job_id = l.job_id
            RETURNING q.job_id, q.attempt, q.leased_at, q.notify
        ),
        j AS (
            UPDATE {schema}.jobs j
            SET state = 2, attempt = d.attempt, started_at = d.leased_at, finished_at = now(), server_id = @server,
                notify = j.notify OR d.notify
            FROM d
            WHERE j.id = d.job_id AND j.id = ANY(@ids)
            RETURNING j.id, j.batch_id, d.notify
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, 2, batch_id FROM j WHERE notify
            RETURNING 1
        )
        SELECT array(SELECT id FROM j) AS acked, (SELECT count(*) FROM s) AS signals
        """;

    // Acquires advisory xact locks in ascending unique_key order BEFORE locking queue rows,
    // matching EnqueueSingleCooldown's lock order to avoid deadlocks and close the READ COMMITTED race.
    private const string AckWithCooldownTemplate = """
        WITH cd_pre AS MATERIALIZED (
            SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:{schema}:cd:' || k.unique_key, 0))
            FROM (
                SELECT DISTINCT unique_key
                FROM {schema}.queue
                WHERE job_id = ANY(@ids) AND lease_id = ANY(@lease_ids)
                  AND unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
                ORDER BY unique_key
            ) k
        ),
        cd_gate AS MATERIALIZED (
            SELECT count(*) AS locked FROM cd_pre
        ),
        l AS MATERIALIZED (
            SELECT q.job_id FROM {schema}.queue q
            CROSS JOIN cd_gate
            WHERE q.job_id = ANY(@ids) AND q.lease_id = ANY(@lease_ids)
            ORDER BY q.job_id
            FOR UPDATE OF q
        ),
        d AS (
            DELETE FROM {schema}.queue q USING l
            WHERE q.job_id = l.job_id
            RETURNING q.job_id, q.attempt, q.leased_at, q.notify, q.unique_key, q.unique_cooldown
        ),
        cd AS (
            INSERT INTO {schema}.unique_cooldowns (unique_key, expires_at)
            SELECT unique_key, now() + MAX(unique_cooldown)
            FROM d
            WHERE unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
            GROUP BY unique_key
            ON CONFLICT (unique_key) DO UPDATE SET expires_at = GREATEST({schema}.unique_cooldowns.expires_at, EXCLUDED.expires_at)
        ),
        j AS (
            UPDATE {schema}.jobs j
            SET state = 2, attempt = d.attempt, started_at = d.leased_at, finished_at = now(), server_id = @server,
                notify = j.notify OR d.notify
            FROM d
            WHERE j.id = d.job_id AND j.id = ANY(@ids)
            RETURNING j.id, j.batch_id, d.notify
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, 2, batch_id FROM j WHERE notify
            RETURNING 1
        )
        SELECT array(SELECT id FROM j) AS acked, (SELECT count(*) FROM s) AS signals
        """;

    internal string AckSql => field ??= Render(AckTemplate);
    internal string AckWithCooldownSql => field ??= Render(AckWithCooldownTemplate);

    /// <summary>
    /// Acknowledges jobs in a batch (§5.3), ignoring lost leases. Returns acknowledged job IDs (Part 6 §4.1) and emits signals as specified in Part
    /// 5 §6.3.
    /// </summary>
    public Task<IReadOnlyList<Guid>> AckAsync(Guid serverId, IReadOnlyList<LeaseRef> leases, CancellationToken ct)
    {
        if (leases.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<Guid>>([]);
        }

        var ids = new Guid[leases.Count];
        var leaseIds = new Guid[leases.Count];
        var hasCooldown = false;
        for (var i = 0; i < leases.Count; i++)
        {
            (ids[i], leaseIds[i]) = (leases[i].JobId, leases[i].LeaseId);
            hasCooldown |= leases[i].HasCooldown;
        }

        return QueryAndSignalAsync(
            hasCooldown ? AckWithCooldownSql : AckSql,
            (Ids: ids, LeaseIds: leaseIds, ServerId: serverId),
            static (ps, s) => BindAck(ps, s.Ids, s.LeaseIds, s.ServerId),
            static async (r, _, c) =>
            {
                await r.ReadAsync(c);
                return ((IReadOnlyList<Guid>)r.GetFieldValue<Guid[]>(0), r.GetInt64(1));
            },
            ct,
            CommandBehavior.SingleRow,
            applyLockTimeout: true);
    }

    internal static void BindAck(NpgsqlParameterCollection ps, Guid[] ids, Guid[] leaseIds, Guid serverId)
    {
        P.Add(ps, "ids", ids);
        P.Add(ps, "lease_ids", leaseIds);
        P.Add(ps, "server", serverId);
    }
}
