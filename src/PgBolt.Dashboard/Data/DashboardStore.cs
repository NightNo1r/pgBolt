using System.Data;
using System.Globalization;
using Npgsql;
using PgBolt.Dashboard.Endpoints;
using PgBolt.Dashboard.Views;
using PgBolt.Postgres;

namespace PgBolt.Dashboard.Data;

/// <summary>
/// Dashboard reads (§6). Each statement uses its own READ COMMITTED, READ ONLY transaction with SET LOCAL
/// statement_timeout. Calls PrepareAsync only when UsePreparedStatements is enabled. Each screen has its own partial
/// file.
/// </summary>
internal sealed partial class DashboardStore(NpgsqlDataSource dataSource, string schema, bool usePreparedStatements,
    PgBoltDashboardOptions options, TimeProvider time, bool hasRedactors = false) : IDisposable
{
    internal const int PageSize = 50;

    private readonly string _schema = SchemaName.Validate(schema);
    private readonly string _timeoutSql = string.Create(CultureInfo.InvariantCulture,
        $"SET LOCAL statement_timeout = {(long)Math.Ceiling(options.QueryTimeout.TotalMilliseconds)}");
    private readonly SemaphoreSlim _queryGate = new(options.MaxConcurrentQueries, options.MaxConcurrentQueries);

    /// <summary>Test hook invoked before each statement with the SQL and parameter binding, so tests can EXPLAIN screen queries.</summary>
    internal Func<string, Action<NpgsqlParameterCollection>, CancellationToken, Task>? OnStatement { get; set; }

    public void Dispose() => _queryGate.Dispose();

    private async Task EnterQueryAsync(CancellationToken ct)
    {
        if (!await _queryGate.WaitAsync(0, ct))
        {
            throw new DashboardOverloadedException(DashboardText.OverloadedError(options.Language));
        }
    }

    private string Render(string template) => template.Replace("{schema}", _schema, StringComparison.Ordinal);

    internal async Task<T> ReadAsync<T>(string sql, Action<NpgsqlParameterCollection> bind,
        Func<NpgsqlDataReader, CancellationToken, Task<T>> read, CancellationToken ct)
    {
        await EnterQueryAsync(ct);
        try
        {
            if (OnStatement is { } observe)
            {
                await observe(sql, bind, ct);
            }
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            await using var batch = new NpgsqlBatch(conn, tx)
            {
                BatchCommands = { new("SET TRANSACTION READ ONLY"), new(_timeoutSql), new(sql) },
            };
            bind(batch.BatchCommands[2].Parameters);
            if (usePreparedStatements)
            {
                await batch.PrepareAsync(ct);
            }
            T result;
            await using (var r = await batch.ExecuteReaderAsync(ct))
            {
                result = await read(r, ct);
            }
            await tx.CommitAsync(ct);
            return result;
        }
        finally
        {
            _queryGate.Release();
        }
    }

    internal async Task<(T1, T2)> ReadBatch2Async<T1, T2>(
        string sql1, Action<NpgsqlParameterCollection> bind1, Func<NpgsqlDataReader, CancellationToken, Task<T1>> read1,
        string sql2, Action<NpgsqlParameterCollection> bind2, Func<NpgsqlDataReader, CancellationToken, Task<T2>> read2,
        CancellationToken ct)
    {
        await EnterQueryAsync(ct);
        try
        {
            if (OnStatement is { } observe)
            {
                await observe(sql1, bind1, ct);
                await observe(sql2, bind2, ct);
            }
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            await using var batch = new NpgsqlBatch(conn, tx)
            {
                BatchCommands = { new("SET TRANSACTION READ ONLY"), new(_timeoutSql), new(sql1), new(sql2) },
            };
            bind1(batch.BatchCommands[2].Parameters);
            bind2(batch.BatchCommands[3].Parameters);
            if (usePreparedStatements)
            {
                await batch.PrepareAsync(ct);
            }
            T1 first;
            T2 second;
            await using (var r = await batch.ExecuteReaderAsync(ct))
            {
                first = await read1(r, ct);
                await r.NextResultAsync(ct);
                second = await read2(r, ct);
            }
            await tx.CommitAsync(ct);
            return (first, second);
        }
        finally
        {
            _queryGate.Release();
        }
    }

    internal async Task<T> InReadTransactionAsync<T>(Func<ReadSession, CancellationToken, Task<T>> work, CancellationToken ct)
    {
        await EnterQueryAsync(ct);
        try
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            var result = await work(new ReadSession(conn, tx, this, usePreparedStatements), ct);
            await tx.CommitAsync(ct);
            return result;
        }
        finally
        {
            _queryGate.Release();
        }
    }

    internal sealed class ReadSession(NpgsqlConnection conn, NpgsqlTransaction tx, DashboardStore store, bool usePreparedStatements)
    {
        private bool _initialized;

        public async Task<T> QueryAsync<T>(string sql, Action<NpgsqlParameterCollection> bind,
            Func<NpgsqlDataReader, CancellationToken, Task<T>> read, CancellationToken ct)
        {
            if (store.OnStatement is { } observe)
            {
                await observe(sql, bind, ct);
            }

            // Piggyback READ ONLY and statement_timeout onto the first query to save a round trip.
            if (!_initialized)
            {
                _initialized = true;
                await using var batch = new NpgsqlBatch(conn, tx)
                {
                    BatchCommands = { new("SET TRANSACTION READ ONLY"), new(store._timeoutSql), new(sql) },
                };
                bind(batch.BatchCommands[2].Parameters);
                if (usePreparedStatements)
                {
                    await batch.PrepareAsync(ct);
                }

                await using var r = await batch.ExecuteReaderAsync(ct);
                return await read(r, ct);
            }

            await using var cmd = new NpgsqlCommand(sql, conn, tx);
            bind(cmd.Parameters);
            if (usePreparedStatements)
            {
                await cmd.PrepareAsync(ct);
            }

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            return await read(reader, ct);
        }
    }

    /// <summary>A chunked scan page. ScannedTo gives the continuation key timestamp only when the budget runs out.</summary>
    internal static Page<T> ToPage<T>(ScanResult<T> result, CursorShape shape) =>
        new(result.Rows, result.Next is { } next ? Cursor.Encode(next, shape) : null,
            result is { Incomplete: true, Next: { } key } ? KeyTime(key, shape) : null);

    /// <summary>Builds a page from up to pageSize + 1 fetched rows. An extra row indicates more data. Next is the last key returned to the caller.</summary>
    internal static Page<T> LimitPage<T>(List<T> fetched, Func<T, ListKey> keyOf, CursorShape shape, int pageSize = PageSize)
    {
        if (fetched.Count <= pageSize)
            return new Page<T>(fetched, null, null);
        fetched.RemoveRange(pageSize, fetched.Count - pageSize);
        return new Page<T>(fetched, Cursor.Encode(keyOf(fetched[^1]), shape), null);
    }

    private static DateTimeOffset KeyTime(ListKey key, CursorShape shape) => shape switch
    {
        CursorShape.Id => UuidV7.GetTimestamp(key.Id),
        CursorShape.AtId or CursorShape.PriorityAtId => new DateTimeOffset(key.At!.Value),
        _ => throw new ArgumentOutOfRangeException(nameof(shape), shape, "Scan pages have no Text cursor."),
    };

    /// <summary>Escapes SQL LIKE/ILIKE metacharacters using backslash.</summary>
    internal static string EscapeLike(string value) =>
        value.Replace("\\", "\\\\", StringComparison.Ordinal)
             .Replace("%", "\\%", StringComparison.Ordinal)
             .Replace("_", "\\_", StringComparison.Ordinal);
}
