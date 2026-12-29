using Npgsql;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string JobInfoBaseColumns = """
        j.id, j.type, j.queue, j.priority, j.args, j.state, j.attempt, j.max_attempts, j.created_at,
               j.started_at, j.finished_at, j.server_id, j.unique_key,
               j.recurring_id, j.scheduled_at, j.parent_id, j.batch_id, j.continuation, j.headers,
               j.progress, j.progress_message
        """;

    private const string JobInfoQueueColumns = """
        q.job_id IS NOT NULL, q.run_at, q.ready, q.lease_owner, q.attempt, q.leased_at, q.cancel_requested,
               q.await_condition, q.cancel_reason
        """;

    private const string GetJobTemplate = $$"""
        SELECT {{JobInfoBaseColumns}},
               {{JobInfoQueueColumns}}
        FROM {schema}.jobs j LEFT JOIN {schema}.queue q ON q.job_id = j.id
        WHERE j.id = @id
        """;

    private const string GetEventsTemplate = """
        SELECT kind, at, server_id, attempt, message, exception
        FROM {schema}.job_events
        WHERE job_id = @id AND at >= @created_from
        ORDER BY at DESC
        LIMIT 50
        """;

    private string GetJobSql => field ??= Render(GetJobTemplate);
    private string GetEventsSql => field ??= Render(GetEventsTemplate);

    /// <summary>Fetches job details and recent lifecycle events for <paramref name="jobId"/>.</summary>
    /// <param name="jobId">Identifier of the job to fetch.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The job view, or <see langword="null"/> if not found.</returns>
    public Task<JobInfo?> GetJobAsync(Guid jobId, CancellationToken ct) =>
        RunAsync<JobInfo?>(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            await using var batch = CreateBatch(conn);
            batch.BatchCommands.Add(new NpgsqlBatchCommand(GetJobSql));
            batch.BatchCommands.Add(new NpgsqlBatchCommand(GetEventsSql));
            P.Add(batch.BatchCommands[0].Parameters, "id", jobId);
            P.Add(batch.BatchCommands[1].Parameters, "id", jobId);
            P.Add(batch.BatchCommands[1].Parameters, "created_from", UuidV7.EventsLowerBound(jobId));
            await PrepareAsync(batch, c);

            await using var r = await batch.ExecuteReaderAsync(c);
            if (!await r.ReadAsync(c))
            {
                return null;
            }

            var info = ReadJobInfoWithQueue(r);

            await r.NextResultAsync(c);
            var events = await r.ReadListAsync(static e => new JobEventInfo(
                (JobEventKind)e.GetInt16(0), e.GetFieldValue<DateTimeOffset>(1), e.GetNullableValue<Guid>(2),
                e.GetNullableValue<int>(3), e.GetNullable<string>(4), e.GetNullable<string>(5)), c);

            var cancelReason = info.CancelReason;
            if (info.State == JobState.Cancelled && cancelReason is null)
            {
                for (var i = 0; i < events.Count; i++)
                {
                    if (events[i].Kind == JobEventKind.Cancelled && events[i].Message is { } msg)
                    {
                        cancelReason = msg;
                        break;
                    }
                }
            }

            return info with { Events = events, CancelReason = cancelReason };
        }, ct);

    /// <summary>Reads <see cref="JobInfoBaseColumns"/> joined with <see cref="JobInfoQueueColumns"/>.</summary>
    private static JobInfo ReadJobInfoWithQueue(NpgsqlDataReader r)
    {
        var stored = r.GetInt16(5);
        var inQueue = r.GetBoolean(21);
        var ready = inQueue && r.GetBoolean(23);
        var leaseOwner = r.GetNullableValue<Guid>(24);
        var awaiting = inQueue && !r.IsDBNull(28);
        var state = Derive(stored, inQueue, ready, leaseOwner, awaiting);
        using var args = System.Text.Json.JsonDocument.Parse(r.GetFieldValue<byte[]>(4));
        var parentId = r.GetNullableValue<Guid>(15);
        var batchId = r.GetNullableValue<Guid>(16);
        var continuation = r.GetNullableValue<short>(17);
        var headers = ReadHeaders(r, 18);
        var progress = r.GetNullableValue<short>(19);
        var progressMessage = r.GetNullable<string>(20);
        var cancelReason = inQueue ? r.GetNullable<string>(29) : null;
        return new JobInfo(
            new JobId(r.GetGuid(0)),
            r.GetString(1),
            r.GetString(2),
            r.GetInt16(3),
            state,
            inQueue ? r.GetInt32(25) : r.GetInt32(6),
            r.GetInt32(7),
            r.GetFieldValue<DateTimeOffset>(8),
            inQueue && !awaiting ? r.GetFieldValue<DateTimeOffset>(22) : null,
            state == JobState.Processing ? r.GetNullableValue<DateTimeOffset>(26) : r.GetNullableValue<DateTimeOffset>(9),
            r.GetNullableValue<DateTimeOffset>(10),
            state == JobState.Processing ? leaseOwner : r.GetNullableValue<Guid>(11),
            r.GetNullable<string>(12),
            inQueue && r.GetBoolean(27),
            args.RootElement.Clone(),
            [],
            r.GetNullable<string>(13),
            r.GetNullableValue<DateTimeOffset>(14),
            WorkflowCodes.ParentJob(continuation, parentId),
            WorkflowCodes.ParentBatch(continuation, parentId),
            batchId is { } b ? new BatchId(b) : null,
            WorkflowCodes.Condition(continuation),
            headers,
            cancelReason,
            progress is { } p ? (int)p : null,
            progressMessage);
    }

    /// <summary>Reads <see cref="JobInfoBaseColumns"/> for terminal jobs with no queue join.</summary>
    private static JobInfo ReadJobInfoSummary(NpgsqlDataReader r, JobState state)
    {
        using var args = System.Text.Json.JsonDocument.Parse(r.GetFieldValue<byte[]>(4));
        var parentId = r.GetNullableValue<Guid>(15);
        var batchId = r.GetNullableValue<Guid>(16);
        var continuation = r.GetNullableValue<short>(17);
        var headers = ReadHeaders(r, 18);
        var progress = r.GetNullableValue<short>(19);
        var progressMessage = r.GetNullable<string>(20);
        return new JobInfo(
            new JobId(r.GetGuid(0)),
            r.GetString(1),
            r.GetString(2),
            r.GetInt16(3),
            state,
            r.GetInt32(6),
            r.GetInt32(7),
            r.GetFieldValue<DateTimeOffset>(8),
            null,
            r.GetNullableValue<DateTimeOffset>(9),
            r.GetNullableValue<DateTimeOffset>(10),
            r.GetNullableValue<Guid>(11),
            r.GetNullable<string>(12),
            false,
            args.RootElement.Clone(),
            [],
            r.GetNullable<string>(13),
            r.GetNullableValue<DateTimeOffset>(14),
            WorkflowCodes.ParentJob(continuation, parentId),
            WorkflowCodes.ParentBatch(continuation, parentId),
            batchId is { } b ? new BatchId(b) : null,
            WorkflowCodes.Condition(continuation),
            headers,
            null,
            progress is { } p ? (int)p : null,
            progressMessage);
    }

    /// <summary>
    /// Client state mapping (core §2, Part 5). Awaiting has a queue row with await_condition and jobs.state = 0. Scheduled has no lease, is not
    /// ready, and is not Awaiting. jobs.state code 1 is unused.
    /// </summary>
    internal static JobState Derive(short stored, bool inQueue, bool ready, Guid? leaseOwner, bool awaiting) => stored switch
    {
        0 when leaseOwner is not null => JobState.Processing,
        0 when awaiting => JobState.Awaiting,
        0 when inQueue && !ready => JobState.Scheduled,
        0 => JobState.Enqueued,
        2 => JobState.Succeeded,
        3 => JobState.Failed,
        4 => JobState.Cancelled,
        _ => throw new InvalidOperationException($"Unknown stored job state {stored}."),
    };
}
