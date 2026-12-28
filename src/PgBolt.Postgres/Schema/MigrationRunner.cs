using Npgsql;

namespace PgBolt.Postgres.Schema;

public sealed class MigrationRunner(NpgsqlDataSource dataSource, string schema, TimeSpan? lockTimeout = null)
{
    private readonly string _schema = SchemaName.Validate(schema);
    private readonly TimeSpan? _lockTimeout = lockTimeout;

    /// <summary>Applies missing migrations in one transaction under a 64-bit transaction-level advisory lock; non-tx migrations run outside a transaction under a session lock.</summary>
    public Task<int> MigrateAsync(CancellationToken ct = default) =>
        MigrateCoreAsync(PgBoltMigrations.All, ct);

    internal async Task<int> MigrateCoreAsync(IReadOnlyList<Migration> migrations, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);

        // Always start under xact lock so no-op and transactional-only startups stay PgBouncer transaction-pooling safe.
        await using var initialTx = await conn.BeginTransactionAsync(ct);
        await ExecAsync(conn, initialTx, PgBoltMigrations.LockKeySql, ct, ("lock_key", _schema));
        await ApplyLockTimeoutAsync(conn, initialTx, ct);
        await ExecAsync(conn, initialTx, PgBoltMigrations.Render(PgBoltMigrations.BootstrapSql, _schema), ct);
        var applied = await ReadAppliedAsync(conn, initialTx, ct);

        var needsNonTx = false;
        for (var i = 0; i < migrations.Count; i++)
        {
            if (migrations[i].IsNonTransactional && !applied.Contains(migrations[i].Version))
            {
                needsNonTx = true;
                break;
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

                await ApplyMigrationAsync(conn, initialTx, m, ct);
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

    private async Task ApplyMigrationAsync(NpgsqlConnection conn, NpgsqlTransaction tx, Migration m, CancellationToken ct)
    {
        try
        {
            await ExecAsync(conn, tx, PgBoltMigrations.Render(m.Sql, _schema), ct);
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
        try
        {
            if (_lockTimeout is { } timeout)
            {
                var ms = Math.Max(1, (int)Math.Ceiling(timeout.TotalMilliseconds));
                await ExecAsync(conn, null, $"SET lock_timeout = '{ms}ms'", ct);
            }

            foreach (var stmt in statements)
            {
                await ExecAsync(conn, null, stmt, ct);
            }
        }
        catch (PostgresException e)
        {
            throw new InvalidOperationException($"PgBolt migration V{m.Version:D3} ({m.Name}) failed in schema '{_schema}': {e.MessageText}", e);
        }
        finally
        {
            if (_lockTimeout is not null)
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
