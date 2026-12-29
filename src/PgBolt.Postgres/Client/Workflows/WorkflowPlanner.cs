using System.Buffers;
using System.Text;
using System.Text.Json;
using PgBolt.Postgres.Storage;

namespace PgBolt.Postgres.Client.Workflows;

/// <summary>
/// Builds a write plan from the graph (§6.1). Batches carry state and total. Jobs carry a continuation code (5 for a member of a waiting batch
/// with no parent of its own, with parent_id set to its batch) and notify for batch members or jobs with children. Enqueue groups contain up to
/// 10,000 rows per (type, queue, priority, max_attempts, retry_delays, delay). External parents are distinct and ordered by ID, since
/// Guid.CompareTo matches PostgreSQL uuid order.
/// </summary>
internal static class WorkflowPlanner
{
    internal const int MaxRowsPerCommand = 10_000;

    private sealed record JobRow(Guid Id, string Type, string Queue, short Priority, int MaxAttempts, int[]? RetryDelays,
        string ArgsJson, DateTime? RunAtUtc, TimeSpan Delay, string? UniqueKey, TimeSpan? UniqueCooldown,
        Guid? ParentId, short? Continuation, bool Notify, Guid? BatchId, string? HeadersJson);

    private readonly record struct GroupKey(string Type, string Queue, short Priority, int MaxAttempts, RetryDelaysKey Retry,
        TimeSpan Delay, TimeSpan? UniqueCooldown);

    public static (WorkflowPlan Plan, IReadOnlyCollection<string> ReadyQueues) Build(IReadOnlyList<BatchNode> batches,
        IReadOnlyList<JobNode> jobs, IReadOnlyList<ExternalNode> external, IReadOnlyDictionary<string, JobDescriptor> dynamic,
        string? traceParent, string? traceState = null, string? baggage = null, TimeSpan? timeout = null)
    {
        var batchRows = new List<WorkflowBatchRow>(batches.Count);
        for (var i = 0; i < batches.Count; i++)
        {
            var b = batches[i];
            batchRows.Add(new WorkflowBatchRow(b.Id, b.Scope.Batch?.Id, b.Parent?.Id,
                b.Parent is { } p ? WorkflowCodes.Code(b.Condition, p.IsBatch) : null,
                b.Awaiting ? WorkflowCodes.BatchAwaiting : WorkflowCodes.BatchActive, b.Members));
        }

        var buckets = new Dictionary<GroupKey, List<JobRow>>();
        var ready = new HashSet<string>(StringComparer.Ordinal);
        var jobOnlyTimeout = batches.Count == 0 ? timeout : null;
        for (var i = 0; i < jobs.Count; i++)
        {
            var row = Row(jobs[i], dynamic);
            if (row.Continuation is null && row.RunAtUtc is null && row.Delay == TimeSpan.Zero)
                ready.Add(row.Queue);
            var key = new GroupKey(row.Type, row.Queue, row.Priority, row.MaxAttempts, new RetryDelaysKey(row.RetryDelays),
                row.Delay, row.UniqueCooldown);
            if (!buckets.TryGetValue(key, out var list))
            {
                list = [];
                buckets[key] = list;
            }
            list.Add(row);
        }

        var groups = new List<EnqueueBatch>(buckets.Count);
        foreach (var (key, list) in buckets)
        {
            for (var offset = 0; offset < list.Count; offset += MaxRowsPerCommand)
            {
                var count = Math.Min(MaxRowsPerCommand, list.Count - offset);
                var ids = new Guid[count];
                var args = new string[count];
                var runAt = new DateTime?[count];
                var uniqueKeys = new string?[count];
                var parentIds = new Guid?[count];
                var continuations = new short?[count];
                var notify = new bool[count];
                var batchIds = new Guid?[count];
                string?[]? headersJson = null;
                for (var i = 0; i < count; i++)
                {
                    var r = list[offset + i];
                    ids[i] = r.Id;
                    args[i] = r.ArgsJson;
                    runAt[i] = r.RunAtUtc;
                    uniqueKeys[i] = r.UniqueKey;
                    parentIds[i] = r.ParentId;
                    continuations[i] = r.Continuation;
                    notify[i] = r.Notify;
                    batchIds[i] = r.BatchId;
                    if (r.HeadersJson is not null)
                    {
                        headersJson ??= new string?[count];
                        headersJson[i] = r.HeadersJson;
                    }
                }

                groups.Add(new EnqueueBatch(key.Type, key.Queue, key.Priority, key.MaxAttempts, key.Retry.Values, traceParent,
                    key.Delay, ids, args, runAt, uniqueKeys)
                {
                    ParentIds = parentIds,
                    Continuations = continuations,
                    Notify = notify,
                    BatchIds = batchIds,
                    HeadersJson = headersJson,
                    TraceState = traceState,
                    Baggage = baggage,
                    UniqueCooldown = key.UniqueCooldown,
                    DeadlineTimeout = jobOnlyTimeout,
                });
            }
        }

        var parents = new List<WorkflowParent>(external.Count);
        if (external.Count > 0)
        {
            var seen = new HashSet<WorkflowParent>(external.Count);
            for (var i = 0; i < external.Count; i++)
            {
                var p = new WorkflowParent(external[i].Id, external[i].IsBatch);
                if (seen.Add(p))
                    parents.Add(p);
            }
            parents.Sort(static (a, b) => a.Id.CompareTo(b.Id));
        }

        return (new WorkflowPlan(batchRows, groups, parents, timeout), ready);
    }

    private static JobRow Row(JobNode job, IReadOnlyDictionary<string, JobDescriptor> dynamic)
    {
        var d = job.Descriptor ?? dynamic[job.JobName!];
        var o = job.Options;
        var activation = job.Parent is null && job.Scope.Batch is { Awaiting: true };
        short? continuation = job.Parent is { } parent
            ? WorkflowCodes.Code(job.Condition, parent.IsBatch)
            : activation ? WorkflowCodes.Activation : (short?)null;
        var parentId = job.Parent?.Id ?? (activation ? job.Scope.Batch!.Id : (Guid?)null);
        int[]? retryDelays = d.RetryDelaysSeconds;
        if (o?.RetryDelays is { } delays)
        {
            retryDelays = new int[delays.Count];
            for (var i = 0; i < delays.Count; i++)
                retryDelays[i] = EnqueueOptionsResolver.ToSeconds(delays[i]);
        }
        return new JobRow(job.Id, d.Name, o?.Queue ?? d.Queue, o?.Priority ?? d.Priority, o?.MaxAttempts ?? d.MaxAttempts,
            retryDelays, job.ArgsJson, o?.RunAt?.UtcDateTime, o?.Delay ?? TimeSpan.Zero, o?.UniqueKey, o?.UniqueCooldown,
            parentId, continuation, Notify: job.Scope.Batch is not null || job.HasChildren, job.Scope.Batch?.Id,
            HeadersJson: SerializeHeaders(o?.Headers));
    }

    internal static string? SerializeHeaders(IReadOnlyDictionary<string, string>? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }

        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var (k, v) in headers)
            {
                writer.WriteString(k, v);
            }

            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }
}
