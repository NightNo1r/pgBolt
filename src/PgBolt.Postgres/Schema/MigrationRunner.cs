using Npgsql;

namespace PgBolt.Postgres.Schema;

/// <summary>Applies and inspects PgBolt schema migrations in PostgreSQL.</summary>
/// <param name="dataSource">PostgreSQL data source used for migrations.</param>
/// <param name="schema">Target schema name.</param>
/// <param name="lockTimeout">Optional lock timeout applied to transactional migration statements.</param>
public sealed class MigrationRunner(NpgsqlDataSource dataSource, string schema, TimeSpan? lockTimeout = null)
{
    private readonly string _schema = SchemaName.Validate(schema);
    private readonly TimeSpan? _lockTimeout = lockTimeout;

    /// <summary>
    /// Applies missing migrations in one transaction under a 64-bit transaction-level advisory lock;
    /// non-tx migrations run outside a transaction under a session lock.
    /// Non-transactional (<c>CONCURRENTLY</c>) migrations require a direct PostgreSQL connection
    /// (not PgBouncer transaction pooling) when upgrading an existing schema.
    /// </summary>
    public Task<int> MigrateAsync(CancellationToken ct = default) =>
        MigrateCoreAsync(PgBoltMigrations.All, ct);

    internal async Task<int> MigrateCoreAsync(IReadOnlyList<Migration> migrations, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        var isFullCatalog = ReferenceEquals(migrations, PgBoltMigrations.All);

        while (true)
        {
            // Use non-blocking pg_try_advisory_xact_lock so a waiting caller never holds a VirtualXID
            // that would deadlock with CREATE INDEX CONCURRENTLY executed by a session-lock holder.
            await using var initialTx = await conn.BeginTransactionAsync(ct);
            var acquired = await ScalarAsync<bool>(conn, initialTx, PgBoltMigrations.TryLockKeySql, ct, ("lock_key", _schema));
            if (!acquired)
            {
                await initialTx.RollbackAsync(ct);
                // Release the VirtualXID before waiting so a session-lock holder running CONCURRENTLY never deadlocks.
                await Task.Delay(25, ct);
                continue;
            }

            await ApplyLockTimeoutAsync(conn, initialTx, ct);
            await ExecAsync(conn, initialTx, PgBoltMigrations.Render(PgBoltMigrations.BootstrapSql, _schema), ct);
            var applied = await ReadAppliedAsync(conn, initialTx, ct);

            // On a brand-new schema created in this transaction, online index replacement (V005)
            // can run inline atomically without session locks or CONCURRENTLY snapshot waits.
            var inlineFresh = isFullCatalog && applied.Count == 0;

            var needsNonTx = false;
            if (!inlineFresh)
            {
                for (var i = 0; i < migrations.Count; i++)
                {
                    if (migrations[i].IsNonTransactional && !applied.Contains(migrations[i].Version))
                    {
                        needsNonTx = true;
                        break;
                    }
                }
            }

            if (!needsNonTx)
            {
                var count = 0;
                foreach (var m in migrations)
                {
                    if (applied.Contains(m.Version))
                    {
                        continue;
                    }

                    await ApplyMigrationAsync(conn, initialTx, m, ct, stripConcurrently: inlineFresh && m.IsNonTransactional);
                    count++;
                }

                await initialTx.CommitAsync(ct);
                return count;
            }

            // Release xact lock before taking session-level lock for unapplied non-transactional migrations (e.g. CONCURRENTLY).
            await initialTx.CommitAsync(ct);

            await ExecAsync(conn, null, PgBoltMigrations.SessionLockSql, ct, ("lock_key", _schema));
            try
            {
                applied = await ReadAppliedAsync(conn, null, ct);
                var count = 0;
                foreach (var m in migrations)
                {
                    if (applied.Contains(m.Version))
                    {
                        continue;
                    }

                    if (m.IsNonTransactional)
                    {
                        await ApplyNonTxMigrationAsync(conn, m, ct);
                    }
                    else
                    {
                        await using var tx = await conn.BeginTransactionAsync(ct);
                        await ApplyLockTimeoutAsync(conn, tx, ct);
                        await ApplyMigrationAsync(conn, tx, m, ct);
                        await tx.CommitAsync(ct);
                    }

                    count++;
                }

                return count;
            }
            finally
            {
                try
                {
                    await ExecAsync(conn, null, PgBoltMigrations.SessionUnlockSql, CancellationToken.None, ("lock_key", _schema));
                }
                catch
                {
                    // Ignore unlock failure on broken connection; Postgres releases session locks on disconnect.
                }
            }
        }
    }

    /// <summary>Returns the highest applied migration version, or <see langword="null"/> if the schema is not initialized.</summary>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The current schema version, or <see langword="null"/>.</returns>
    public async Task<int?> GetCurrentVersionAsync(CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using (var check = new NpgsqlCommand("SELECT to_regclass(@t) IS NOT NULL", conn))
        {
            check.Parameters.AddWithValue("t", $"{_schema}.schema_version");
            if (!(bool)(await check.ExecuteScalarAsync(ct))!)
            {
                return null;
            }
        }

        await using var cmd = new NpgsqlCommand(PgBoltMigrations.Render("SELECT max(version) FROM {schema}.schema_version", _schema), conn);
        return await cmd.ExecuteScalarAsync(ct) is int v ? v : null;
    }

    private async Task ApplyLockTimeoutAsync(NpgsqlConnection conn, NpgsqlTransaction? tx, CancellationToken ct)
    {
        if (_lockTimeout is not { } timeout)
        {
            return;
        }

        var ms = Math.Max(1, (int)Math.Ceiling(timeout.TotalMilliseconds));
        await ExecAsync(conn, tx, $"SET LOCAL lock_timeout = '{ms}ms'", ct);
    }

    private async Task<HashSet<int>> ReadAppliedAsync(NpgsqlConnection conn, NpgsqlTransaction? tx, CancellationToken ct)
    {
        var applied = new HashSet<int>();
        await using var cmd = new NpgsqlCommand(PgBoltMigrations.Render("SELECT version FROM {schema}.schema_version", _schema), conn, tx);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            applied.Add(r.GetInt32(0));
        }

        return applied;
    }

    private async Task ApplyMigrationAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, Migration m, CancellationToken ct, bool stripConcurrently = false)
    {
        var sql = PgBoltMigrations.Render(m.Sql, _schema);
        if (stripConcurrently)
        {
            sql = sql
                .Replace("CREATE INDEX CONCURRENTLY", "CREATE INDEX", StringComparison.OrdinalIgnoreCase)
                .Replace("DROP INDEX CONCURRENTLY", "DROP INDEX", StringComparison.OrdinalIgnoreCase);
        }

        try
        {
            await ExecAsync(conn, tx, sql, ct);
        }
        catch (PostgresException e)
        {
            throw new InvalidOperationException($"PgBolt migration V{m.Version:D3} ({m.Name}) failed in schema '{_schema}': {e.MessageText}", e);
        }

        await ExecAsync(conn, tx, PgBoltMigrations.Render("INSERT INTO {schema}.schema_version (version, applied_at) VALUES (@v, now())", _schema), ct, ("v", m.Version));
    }

    private async Task ApplyNonTxMigrationAsync(NpgsqlConnection conn, Migration m, CancellationToken ct)
    {
        var rendered = PgBoltMigrations.Render(m.Sql, _schema);
        var statements = SplitStatements(rendered);
        var lockTimeoutSql = _lockTimeout is { } timeout
            ? $"SET lock_timeout = '{Math.Max(1, (int)Math.Ceiling(timeout.TotalMilliseconds))}ms'"
            : null;
        var lockTimeoutActive = false;

        try
        {
            foreach (var stmt in statements)
            {
                // CREATE/DROP INDEX CONCURRENTLY only takes SHARE UPDATE EXCLUSIVE and waits on unrelated
                // database-wide snapshots; a short lock_timeout would abort it with 55P03 and leave INVALID indexes.
                if (IsConcurrentIndexStatement(stmt))
                {
                    if (lockTimeoutActive)
                    {
                        await ExecAsync(conn, null, "RESET lock_timeout", ct);
                        lockTimeoutActive = false;
                    }
                }
                else if (lockTimeoutSql is not null && !lockTimeoutActive)
                {
                    await ExecAsync(conn, null, lockTimeoutSql, ct);
                    lockTimeoutActive = true;
                }

                await ExecAsync(conn, null, stmt, ct);
                if (IsJobsParentOnlyCreate(stmt))
                {
                    lockTimeoutActive = await AttachJobsParentPartitionsAsync(conn, lockTimeoutSql, lockTimeoutActive, ct);
                }
            }
        }
        catch (PostgresException e)
        {
            throw new InvalidOperationException($"PgBolt migration V{m.Version:D3} ({m.Name}) failed in schema '{_schema}': {e.MessageText}", e);
        }
        finally
        {
            if (lockTimeoutActive)
            {
                try
                {
                    await ExecAsync(conn, null, "RESET lock_timeout", CancellationToken.None);
                }
                catch
                {
                    // Connection may be broken.
                }
            }
        }

        await ExecAsync(conn, null, PgBoltMigrations.Render("INSERT INTO {schema}.schema_version (version, applied_at) VALUES (@v, now())", _schema), ct, ("v", m.Version));
    }

    private static bool IsConcurrentIndexStatement(string stmt) =>
        stmt.Contains("CREATE INDEX CONCURRENTLY", StringComparison.OrdinalIgnoreCase)
        || stmt.Contains("DROP INDEX CONCURRENTLY", StringComparison.OrdinalIgnoreCase);

    private static bool IsJobsParentOnlyCreate(string stmt) =>
        stmt.Contains("jobs_parent_v2 ON ONLY", StringComparison.OrdinalIgnoreCase);

    private async Task<bool> AttachJobsParentPartitionsAsync(
        NpgsqlConnection conn, string? lockTimeoutSql, bool lockTimeoutActive, CancellationToken ct)
    {
        var partitions = new List<(string Schema, string Name)>();
        await using (var cmd = new NpgsqlCommand(
                         PgBoltMigrations.Render("""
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
                             """, _schema), conn))
        {
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                partitions.Add((r.GetString(0), r.GetString(1)));
            }
        }

        foreach (var (partSchema, partName) in partitions)
        {
            var qSchema = QuoteIdent(partSchema);
            var qTable = QuoteIdent(partName);
            var idxName = $"{partName}_parent_v2";
            var qIdx = QuoteIdent(idxName);
            var isValid = await ScalarNullableAsync<bool>(conn, null, """
                SELECT x.indisvalid
                FROM pg_index x
                JOIN pg_class c ON c.oid = x.indexrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = @schema AND c.relname = @idx
                """, ct, ("schema", partSchema), ("idx", idxName));

            if (lockTimeoutActive)
            {
                await ExecAsync(conn, null, "RESET lock_timeout", ct);
                lockTimeoutActive = false;
            }

            if (isValid == false)
            {
                await ExecAsync(conn, null, $"DROP INDEX CONCURRENTLY IF EXISTS {qSchema}.{qIdx}", ct);
            }

            await ExecAsync(conn, null,
                $"CREATE INDEX CONCURRENTLY IF NOT EXISTS {qIdx} ON {qSchema}.{qTable} (parent_id, id) WHERE continuation IN (1, 2, 3, 4, 6, 7, 8, 9)", ct);

            if (lockTimeoutSql is not null)
            {
                await ExecAsync(conn, null, lockTimeoutSql, ct);
                lockTimeoutActive = true;
            }

            await ExecAsync(conn, null,
                $"ALTER INDEX {_schema}.jobs_parent_v2 ATTACH PARTITION {qSchema}.{qIdx}", ct);
        }

        return lockTimeoutActive;
    }

    private static string QuoteIdent(string ident) => $"\"{ident.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";

    /// <summary>Splits SQL script into individual statements outside quotes, dollar quotes, double quotes, and nested comments.</summary>
    internal static List<string> SplitStatements(string sql)
    {
        var result = new List<string>();
        var start = 0;
        var inSingle = false;
        var inDouble = false;
        var inLineComment = false;
        var blockDepth = 0;
        string? dollarTag = null;

        for (var i = 0; i < sql.Length; i++)
        {
            var c = sql[i];
            var next = i + 1 < sql.Length ? sql[i + 1] : '\0';

            if (inLineComment)
            {
                if (c == '\n')
                {
                    inLineComment = false;
                }

                continue;
            }

            if (blockDepth > 0)
            {
                if (c == '/' && next == '*')
                {
                    blockDepth++;
                    i++;
                }
                else if (c == '*' && next == '/')
                {
                    blockDepth--;
                    i++;
                }

                continue;
            }

            if (dollarTag is not null)
            {
                if (c == '$' && sql.AsSpan(i).StartsWith(dollarTag.AsSpan(), StringComparison.Ordinal))
                {
                    i += dollarTag.Length - 1;
                    dollarTag = null;
                }

                continue;
            }

            if (inSingle)
            {
                if (c == '\'')
                {
                    if (next == '\'')
                    {
                        i++;
                    }
                    else
                    {
                        inSingle = false;
                    }
                }

                continue;
            }

            if (inDouble)
            {
                if (c == '"')
                {
                    if (next == '"')
                    {
                        i++;
                    }
                    else
                    {
                        inDouble = false;
                    }
                }

                continue;
            }

            if (c == '-' && next == '-')
            {
                inLineComment = true;
                i++;
                continue;
            }

            if (c == '/' && next == '*')
            {
                blockDepth = 1;
                i++;
                continue;
            }

            if (c == '\'')
            {
                inSingle = true;
                continue;
            }

            if (c == '"')
            {
                inDouble = true;
                continue;
            }

            if (c == '$' && TryReadDollarTag(sql, i, out var tag))
            {
                dollarTag = tag;
                i += tag.Length - 1;
                continue;
            }

            if (c == ';')
            {
                var segment = sql[start..i].Trim();
                if (!string.IsNullOrEmpty(segment))
                {
                    result.Add(segment);
                }

                start = i + 1;
            }
        }

        var tail = sql[start..].Trim();
        if (!string.IsNullOrEmpty(tail))
        {
            result.Add(tail);
        }

        return result;
    }

    private static bool TryReadDollarTag(string sql, int start, out string tag)
    {
        tag = string.Empty;
        if (start + 1 >= sql.Length)
        {
            return false;
        }

        var i = start + 1;
        if (sql[i] == '$')
        {
            tag = "$$";
            return true;
        }

        if (!IsDollarTagStart(sql[i]))
        {
            return false;
        }

        i++;
        while (i < sql.Length && IsDollarTagChar(sql[i]))
        {
            i++;
        }

        if (i < sql.Length && sql[i] == '$')
        {
            tag = sql[start..(i + 1)];
            return true;
        }

        return false;
    }

    private static bool IsDollarTagStart(char c) =>
        (c is >= 'a' and <= 'z') || (c is >= 'A' and <= 'Z') || c == '_';

    private static bool IsDollarTagChar(char c) =>
        IsDollarTagStart(c) || (c is >= '0' and <= '9');

    private static Task<T> ScalarAsync<T>(NpgsqlConnection conn, NpgsqlTransaction? tx, string sql, CancellationToken ct,
        params ReadOnlySpan<(string Name, object Value)> ps)
    {
        var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (name, value) in ps)
        {
            cmd.Parameters.AddWithValue(name, value);
        }

        return ScalarAndDisposeAsync<T>(cmd, ct);
    }

    private static async Task<T> ScalarAndDisposeAsync<T>(NpgsqlCommand cmd, CancellationToken ct)
    {
        await using (cmd)
        {
            return (T)(await cmd.ExecuteScalarAsync(ct))!;
        }
    }

    private static Task<T?> ScalarNullableAsync<T>(NpgsqlConnection conn, NpgsqlTransaction? tx, string sql, CancellationToken ct,
        params ReadOnlySpan<(string Name, object Value)> ps)
        where T : struct
    {
        var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (name, value) in ps)
        {
            cmd.Parameters.AddWithValue(name, value);
        }

        return ScalarNullableAndDisposeAsync<T>(cmd, ct);
    }

    private static async Task<T?> ScalarNullableAndDisposeAsync<T>(NpgsqlCommand cmd, CancellationToken ct)
        where T : struct
    {
        await using (cmd)
        {
            return await cmd.ExecuteScalarAsync(ct) is T v ? v : null;
        }
    }

    private static Task ExecAsync(NpgsqlConnection conn, NpgsqlTransaction? tx, string sql, CancellationToken ct,
        params ReadOnlySpan<(string Name, object Value)> ps)
    {
        var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (name, value) in ps)
        {
            cmd.Parameters.AddWithValue(name, value);
        }

        return ExecAndDisposeAsync(cmd, ct);
    }

    private static async Task ExecAndDisposeAsync(NpgsqlCommand cmd, CancellationToken ct)
    {
        await using (cmd)
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }
}
