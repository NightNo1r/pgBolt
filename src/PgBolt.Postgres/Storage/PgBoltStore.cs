using System.Data;
using Npgsql;
using PgBolt.Postgres.Client;

namespace PgBolt.Postgres.Storage;

/// <summary>Hot-path SQL, organized by operation in partial files. Each operation takes one round trip.</summary>
public sealed partial class PgBoltStore
{
    private const int MaxStatementAttempts = DbRetry.MaxAttempts;

    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _prepare;
    private readonly bool _retryOnConflict;
    private readonly TimeSpan? _hotPathLockTimeout;
    private readonly string? _lockTimeoutText;
    private readonly TimeSpan? _statementTimeout;
    private readonly string? _statementTimeoutText;
    private readonly TimeSpan? _idleInTransactionTimeout;
    private readonly string? _idleInTransactionTimeoutText;
    private readonly string? _sessionTimeoutsSql;

    /// <summary>Initializes a new <see cref="PgBoltStore"/> targeting <paramref name="schema"/>.</summary>
    /// <param name="dataSource">PostgreSQL data source.</param>
    /// <param name="schema">Schema containing the PgBolt tables.</param>
    /// <param name="usePreparedStatements">Whether to prepare storage statements.</param>
    public PgBoltStore(NpgsqlDataSource dataSource, string schema, bool usePreparedStatements)
        : this(dataSource, schema, usePreparedStatements, retryOnConflict: true)
    {
    }

    /// <param name="dataSource">PostgreSQL data source.</param>
    /// <param name="schema">Schema containing the PgBolt tables.</param>
    /// <param name="usePreparedStatements">Whether to prepare storage statements.</param>
    /// <param name="retryOnConflict">Set to false only in tests that verify deadlock avoidance.</param>
    internal PgBoltStore(NpgsqlDataSource dataSource, string schema, bool usePreparedStatements, bool retryOnConflict)
    {
        _dataSource = dataSource ?? throw new ArgumentNullException(nameof(dataSource));
        Schema = SchemaName.Validate(schema);
        _prepare = usePreparedStatements;
        _retryOnConflict = retryOnConflict;
    }

    /// <summary>Validated PostgreSQL schema name targeted by this store.</summary>
    public string Schema { get; }

    // The load harness counts submitted commands and batches, including retries.
    internal Action? DequeueExecuting { get; set; }
    internal Action<string>? OnRetry { get; init; }
    internal TimeSpan? CommandTimeout { get; init; }
    internal IJobArgsRedactor? ArgsRedactor { get; init; }

    internal TimeSpan? HotPathLockTimeout
    {
        get => _hotPathLockTimeout;
        init
        {
            _hotPathLockTimeout = value;
            _lockTimeoutText = FormatTimeoutMs(value);
            _sessionTimeoutsSql = BuildSessionTimeoutsSql(_lockTimeoutText, _statementTimeoutText, _idleInTransactionTimeoutText);
        }
    }

    internal TimeSpan? StatementTimeout
    {
        get => _statementTimeout;
        init
        {
            _statementTimeout = value;
            _statementTimeoutText = FormatTimeoutMs(value);
            _sessionTimeoutsSql = BuildSessionTimeoutsSql(_lockTimeoutText, _statementTimeoutText, _idleInTransactionTimeoutText);
        }
    }

    internal TimeSpan? IdleInTransactionTimeout
    {
        get => _idleInTransactionTimeout;
        init
        {
            _idleInTransactionTimeout = value;
            _idleInTransactionTimeoutText = FormatTimeoutMs(value);
            _sessionTimeoutsSql = BuildSessionTimeoutsSql(_lockTimeoutText, _statementTimeoutText, _idleInTransactionTimeoutText);
        }
    }

    private bool HasSessionTimeouts => _sessionTimeoutsSql is not null;

    private static string? FormatTimeoutMs(TimeSpan? value) =>
        value is { } t ? Math.Max(1, (int)Math.Ceiling(t.TotalMilliseconds)) + "ms" : null;

    private static string? BuildSessionTimeoutsSql(string? lockMs, string? stmtMs, string? idleMs)
    {
        if (lockMs is null && stmtMs is null && idleMs is null)
        {
            return null;
        }

        var parts = new List<string>(3);
        if (lockMs is not null)
        {
            parts.Add($"set_config('lock_timeout', '{lockMs}', true)");
        }

        if (stmtMs is not null)
        {
            parts.Add($"set_config('statement_timeout', '{stmtMs}', true)");
        }

        if (idleMs is not null)
        {
            parts.Add($"set_config('idle_in_transaction_session_timeout', '{idleMs}', true)");
        }

        return "SELECT " + string.Join(", ", parts);
    }

    private void AddLockTimeoutCommand(NpgsqlBatch batch)
    {
        batch.BatchCommands.Add(new NpgsqlBatchCommand(_sessionTimeoutsSql!));
    }

    private async Task ApplyTransactionTimeoutsAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        if (_sessionTimeoutsSql is null)
        {
            return;
        }

        await using var cmd = CreateCommand(_sessionTimeoutsSql, conn, tx);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private NpgsqlCommand CreateCommand(string sql, NpgsqlConnection conn, NpgsqlTransaction? tx = null)
    {
        var cmd = new NpgsqlCommand(sql, conn, tx);
        ApplyTimeout(cmd);
        return cmd;
    }

    private NpgsqlBatch CreateBatch(NpgsqlConnection conn, NpgsqlTransaction? tx = null)
    {
        var batch = new NpgsqlBatch(conn, tx);
        ApplyTimeout(batch);
        return batch;
    }

    private void ApplyTimeout(NpgsqlCommand cmd)
    {
        if (CommandTimeout is { } timeout)
        {
            cmd.CommandTimeout = Math.Max(1, (int)Math.Ceiling(timeout.TotalSeconds));
        }
    }

    private void ApplyTimeout(NpgsqlBatch batch)
    {
        if (CommandTimeout is { } timeout)
        {
            batch.Timeout = Math.Max(1, (int)Math.Ceiling(timeout.TotalSeconds));
        }
    }

    private string Render(string template) => template.Replace("{schema}", Schema, StringComparison.Ordinal);

    private Task PrepareAsync(NpgsqlCommand cmd, CancellationToken ct) =>
        _prepare ? cmd.PrepareAsync(ct) : Task.CompletedTask;

    private Task PrepareAsync(NpgsqlBatch batch, CancellationToken ct) =>
        _prepare ? batch.PrepareAsync(ct) : Task.CompletedTask;

    private Task<T> RunAsync<T>(Func<CancellationToken, Task<T>> op, CancellationToken ct) =>
        _retryOnConflict ? DbRetry.RunAsync(op, ct, OnRetry) : op(ct);

    private Task<T> RunRollbackSafeAsync<T>(Func<CancellationToken, Task<T>> op, CancellationToken ct) =>
        _retryOnConflict ? DbRetry.RunAsync(op, ct, OnRetry, rollbackSafeOnly: true) : op(ct);

    private Task<T> QueryAsync<T>(string sql, Action<NpgsqlParameterCollection> bind,
        Func<NpgsqlDataReader, CancellationToken, Task<T>> read, CancellationToken ct, Action? executing = null) =>
        RunAsync(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            await using var cmd = new NpgsqlCommand(sql, conn);
            ApplyTimeout(cmd);
            bind(cmd.Parameters);
            await PrepareAsync(cmd, c);
            executing?.Invoke();
            await using var reader = await cmd.ExecuteReaderAsync(c);
            return await read(reader, c);
        }, ct);

    private async Task<TResult> QueryAsync<TState, TResult>(
        string sql,
        TState state,
        Action<NpgsqlParameterCollection, TState> bind,
        Func<NpgsqlDataReader, TState, CancellationToken, Task<TResult>> read,
        CancellationToken ct,
        CommandBehavior behavior = CommandBehavior.Default,
        Action? executing = null,
        bool applyLockTimeout = false,
        bool rollbackSafeOnly = false)
    {
        var useLockTimeout = applyLockTimeout && HasSessionTimeouts;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var conn = await _dataSource.OpenConnectionAsync(ct);
                if (useLockTimeout)
                {
                    await using var batch = CreateBatch(conn);
                    AddLockTimeoutCommand(batch);
                    var batchCmd = new NpgsqlBatchCommand(sql);
                    bind(batchCmd.Parameters, state);
                    batch.BatchCommands.Add(batchCmd);
                    if (_prepare)
                    {
                        await batch.PrepareAsync(ct);
                    }

                    executing?.Invoke();
                    await using var batchReader = await batch.ExecuteReaderAsync(ct);
                    await batchReader.NextResultAsync(ct);
                    return await read(batchReader, state, ct);
                }

                await using var cmd = CreateCommand(sql, conn);
                bind(cmd.Parameters, state);
                if (_prepare)
                {
                    await cmd.PrepareAsync(ct);
                }

                executing?.Invoke();
                await using var reader = await cmd.ExecuteReaderAsync(behavior, ct);
                return await read(reader, state, ct);
            }
            catch (Exception e) when (_retryOnConflict && attempt < MaxStatementAttempts && !ct.IsCancellationRequested
                                      && (rollbackSafeOnly ? DbRetry.IsRollbackSafe(e) : DbRetry.IsRetryable(e)))
            {
                OnRetry?.Invoke(DbRetry.GetReason(e));
                await Task.Delay(DbRetry.GetDelay(attempt), ct);
            }
        }
    }

    private Task<TResult> QuerySingleAsync<TState, TResult>(
        string sql,
        TState state,
        Action<NpgsqlParameterCollection, TState> bind,
        Func<NpgsqlDataReader, TState, CancellationToken, Task<TResult>> read,
        CancellationToken ct,
        bool applyLockTimeout = false,
        bool rollbackSafeOnly = false) =>
        QueryAsync(sql, state, bind, read, ct, CommandBehavior.SingleRow,
            applyLockTimeout: applyLockTimeout, rollbackSafeOnly: rollbackSafeOnly);

    /// <summary>In-process resolver wakeup (Part 5 §6.3). Null disables signaling for stores without DI and in tests.</summary>
    internal ICompletionSignal? Completions { get; init; }

    /// <summary>Wakes the local resolver when a finalization statement writes signals (§6.3).</summary>
    private void SignalCompletions(long signals)
    {
        if (signals > 0)
            Completions?.Signal();
    }

    /// <summary>
    /// Runs an autocommit finalization statement with QueryAsync (§6.3). The delegate returns the result and the number of signals written. Wake the
    /// resolver only after QueryAsync completes. The reader remains open inside the delegate, and the implicit transaction commits at Sync after
    /// result rows. A resolver woken earlier would miss the signal and wait for ResolverInterval.
    /// </summary>
    private async Task<T> QueryAndSignalAsync<T>(string sql, Action<NpgsqlParameterCollection> bind,
        Func<NpgsqlDataReader, CancellationToken, Task<(T Result, long Signals)>> read, CancellationToken ct)
    {
        var (result, signals) = await QueryAsync(sql, bind, read, ct);
        SignalCompletions(signals);
        return result;
    }

    private async Task<TResult> QueryAndSignalAsync<TState, TResult>(
        string sql,
        TState state,
        Action<NpgsqlParameterCollection, TState> bind,
        Func<NpgsqlDataReader, TState, CancellationToken, Task<(TResult Result, long Signals)>> read,
        CancellationToken ct,
        CommandBehavior behavior = CommandBehavior.Default,
        bool applyLockTimeout = false)
    {
        var (result, signals) = await QueryAsync(sql, state, bind, read, ct, behavior, applyLockTimeout: applyLockTimeout);
        SignalCompletions(signals);
        return result;
    }

    private Task<int> NonQueryAsync(string sql, Action<NpgsqlParameterCollection> bind, CancellationToken ct) =>
        RunAsync(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            await using var cmd = new NpgsqlCommand(sql, conn);
            ApplyTimeout(cmd);
            bind(cmd.Parameters);
            await PrepareAsync(cmd, c);
            return await cmd.ExecuteNonQueryAsync(c);
        }, ct);

    private async Task<int> NonQueryAsync<TState>(
        string sql,
        TState state,
        Action<NpgsqlParameterCollection, TState> bind,
        CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var conn = await _dataSource.OpenConnectionAsync(ct);
                await using var cmd = new NpgsqlCommand(sql, conn);
                ApplyTimeout(cmd);
                bind(cmd.Parameters, state);
                if (_prepare)
                {
                    await cmd.PrepareAsync(ct);
                }

                return await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Exception e) when (_retryOnConflict && attempt < MaxStatementAttempts && !ct.IsCancellationRequested && DbRetry.IsRetryable(e))
            {
                OnRetry?.Invoke(DbRetry.GetReason(e));
                await Task.Delay(DbRetry.GetDelay(attempt), ct);
            }
        }
    }
}
