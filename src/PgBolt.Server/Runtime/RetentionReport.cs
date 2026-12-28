using System.Globalization;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging;
using PgBolt.Postgres;
using PgBolt.Postgres.Schema;

namespace PgBolt.Server.Runtime;

/// <summary>Logs and deferred-partition metrics for a retention pass; core does not emit them, so levels are chosen here.</summary>
internal static partial class RetentionReport
{
    internal const int PinnedWarningDays = 7;
    internal const int PartitionCountSlack = 30;

    public static void Write(ILogger logger, RetentionResult result, PgBoltOptions core, PgBoltMetrics metrics)
    {
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(result);
        ArgumentNullException.ThrowIfNull(core);
        ArgumentNullException.ThrowIfNull(metrics);

        var max = core.RetentionCompactionMaxLiveJobs;
        var summary = Aggregate(result);
        Emit(logger, result, core, metrics, max, summary);
    }

    private static RetentionSummary Aggregate(RetentionResult result)
    {
        Dictionary<DeferReason, int>? reasonCounts = null;
        var tooManyCount = 0;
        var replicatedCount = 0;
        var oldReplicatedCount = 0;
        var oldReplicatedMinDay = DateOnly.MaxValue;
        long deferredLive = 0;
        var oldestDeferredDay = DateOnly.MaxValue;
        List<DeferredPartition>? tooManyWarnings = null;
        Dictionary<string, int>? holdTimeouts = null;
        Dictionary<string, (int Count, int MaxOverdue)>? lockTimeouts = null;
        List<DeferredPartition>? dropFailures = null;

        // Single pass over result.Deferred: metrics, pinned counters, and groupings for warnings/errors.
        foreach (var d in result.Deferred)
        {
            reasonCounts ??= [];
            ref var reasonCount = ref CollectionsMarshal.GetValueRefOrAddDefault(reasonCounts, d.Reason, out _);
            reasonCount++;

            switch (d.Reason)
            {
                case DeferReason.LiveJobs:
                    tooManyCount++;
                    deferredLive += d.LiveJobs ?? 0;
                    if (d.Day < oldestDeferredDay)
                    {
                        oldestDeferredDay = d.Day;
                    }
                    if (d.OverdueDays >= PinnedWarningDays)
                    {
                        tooManyWarnings ??= [];
                        tooManyWarnings.Add(d);
                    }
                    break;
                case DeferReason.Replicated:
                    replicatedCount++;
                    deferredLive += d.LiveJobs ?? 0;
                    if (d.Day < oldestDeferredDay)
                    {
                        oldestDeferredDay = d.Day;
                    }
                    if (d.OverdueDays >= PinnedWarningDays)
                    {
                        oldReplicatedCount++;
                        if (d.Day < oldReplicatedMinDay)
                        {
                            oldReplicatedMinDay = d.Day;
                        }
                    }
                    break;
                case DeferReason.HoldTimeout:
                    holdTimeouts ??= new Dictionary<string, int>(StringComparer.Ordinal);
                    ref var holdCount = ref CollectionsMarshal.GetValueRefOrAddDefault(holdTimeouts, d.Table, out _);
                    holdCount++;
                    break;
                case DeferReason.LockTimeout:
                case DeferReason.DropLockTimeout:
                    lockTimeouts ??= new Dictionary<string, (int Count, int MaxOverdue)>(StringComparer.Ordinal);
                    ref var entry = ref CollectionsMarshal.GetValueRefOrAddDefault(lockTimeouts, d.Table, out var exists);
                    entry = exists
                        ? (entry.Count + 1, Math.Max(entry.MaxOverdue, d.OverdueDays))
                        : (1, d.OverdueDays);
                    break;
                case DeferReason.DropFailed:
                    dropFailures ??= [];
                    dropFailures.Add(d);
                    break;
            }
        }

        return new RetentionSummary(
            reasonCounts,
            tooManyCount,
            replicatedCount,
            oldReplicatedCount,
            oldReplicatedMinDay,
            deferredLive,
            oldestDeferredDay,
            tooManyWarnings,
            holdTimeouts,
            lockTimeouts,
            dropFailures);
    }

    private static void Emit(ILogger logger, RetentionResult result, PgBoltOptions core, PgBoltMetrics metrics, int max,
        RetentionSummary summary)
    {
        if (summary.ReasonCounts is not null)
        {
            foreach (var (reason, count) in summary.ReasonCounts)
            {
                metrics.RetentionDeferred(reason.ToString(), count);
            }
        }

        if (result.DroppedJobsPartitions.Count + result.DroppedEventsPartitions.Count + result.DroppedCompactionRemnants > 0)
            Log.RetentionPartitionsDropped(logger, result.DroppedJobsPartitions.Count, Days(result.DroppedJobsPartitions),
                result.DroppedEventsPartitions.Count, Days(result.DroppedEventsPartitions), result.DroppedCompactionRemnants);

        if (result.DeletedBatches > 0)
            Log.RetentionBatchesDeleted(logger, result.DeletedBatches);

        var pinned = result.Pinned.Count + summary.TooManyCount + summary.ReplicatedCount;
        metrics.SetRetentionPartitions(result.AttachedJobsPartitions, pinned, result.AttachedEventPartitions);
        if (pinned > 0)
        {
            var compacted = 0;
            var live = summary.DeferredLive;
            var oldest = summary.OldestDeferredDay;
            foreach (var p in result.Pinned)
            {
                if (p.Compacted)
                {
                    compacted++;
                }
                live += p.LiveJobs;
                if (p.Day < oldest)
                {
                    oldest = p.Day;
                }
            }
            Log.RetentionPinnedPartitions(logger, pinned, compacted, result.Pinned.Count - compacted,
                summary.TooManyCount, max, summary.ReplicatedCount, live, Day(oldest));
        }

        if (summary.TooManyWarnings is not null)
        {
            foreach (var d in summary.TooManyWarnings)
            {
                Log.RetentionPartitionTooManyLiveJobs(logger, Day(d.Day), LiveText(d.LiveJobs, max), max, d.OverdueDays);
            }
        }

        if (summary.OldReplicatedCount > 0)
        {
            Log.RetentionCompactionSkippedReplication(logger, summary.OldReplicatedCount, Day(summary.OldReplicatedMinDay));
        }

        if (core.JobsRetention is { } retention)
        {
            var effectiveRetention = core.FailedJobsRetention is { } failed && failed > retention
                ? failed
                : retention;
            var normal = core.PartitionDaysAhead + PartitionCatalog.RetentionDays(effectiveRetention) + 1;
            if (result.AttachedJobsPartitions > normal + PartitionCountSlack)
                Log.RetentionTooManyAttachedPartitions(logger, result.AttachedJobsPartitions, normal);
        }

        if (summary.HoldTimeouts is not null)
        {
            foreach (var (table, count) in summary.HoldTimeouts)
            {
                Log.RetentionHoldTimeout(logger, table, count);
            }
        }

        if (summary.LockTimeouts is not null)
        {
            foreach (var (table, (count, overdue)) in summary.LockTimeouts)
            {
                Log.RetentionDeferredByLockTimeout(logger, overdue >= 1 ? LogLevel.Warning : LogLevel.Debug, count, table, overdue);
            }
        }

        if (summary.DropFailures is not null)
        {
            foreach (var d in summary.DropFailures)
            {
                Log.RetentionRemnantDropFailed(logger, d.Table, Day(d.Day), d.Error);
            }
        }
    }

    private sealed record RetentionSummary(
        Dictionary<DeferReason, int>? ReasonCounts,
        int TooManyCount,
        int ReplicatedCount,
        int OldReplicatedCount,
        DateOnly OldReplicatedMinDay,
        long DeferredLive,
        DateOnly OldestDeferredDay,
        List<DeferredPartition>? TooManyWarnings,
        Dictionary<string, int>? HoldTimeouts,
        Dictionary<string, (int Count, int MaxOverdue)>? LockTimeouts,
        List<DeferredPartition>? DropFailures);

    private static string Day(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private static string Days(IEnumerable<DateOnly> days) => string.Join(", ", days.Select(Day));

    /// <summary>LiveJobs = T + 1 indicates "more than T" (§5.1).</summary>
    private static string LiveText(int? live, int max) =>
        live > max ? $">{max}" : (live ?? 0).ToString(CultureInfo.InvariantCulture);

    private static partial class Log
    {
        [LoggerMessage(EventId = 5100, EventName = nameof(RetentionPartitionsDropped), Level = LogLevel.Information,
            Message = "PgBolt retention: dropped {JobsCount} jobs partitions [{JobsDays}], {EventsCount} job_events partitions [{EventsDays}] and {Remnants} compaction remnants.")]
        internal static partial void RetentionPartitionsDropped(ILogger logger, int jobsCount, string jobsDays, int eventsCount, string eventsDays,
            int remnants);

        [LoggerMessage(EventId = 5101, EventName = nameof(RetentionBatchesDeleted), Level = LogLevel.Information,
            Message = "PgBolt retention: deleted {Count} finished batches rows older than JobsRetention.")]
        internal static partial void RetentionBatchesDeleted(ILogger logger, int count);

        [LoggerMessage(EventId = 5102, EventName = nameof(RetentionPinnedPartitions), Level = LogLevel.Information,
            Message = "PgBolt retention: {Count} jobs partitions are pinned by live jobs: {Compacted} compacted now, {Small} left as is (few terminal rows), {TooMany} not compactable (more than {Max} live jobs), {Replicated} skipped (logical replication); {Live} live jobs in total, oldest day {Oldest}.")]
        internal static partial void RetentionPinnedPartitions(ILogger logger, int count, int compacted, int small, int tooMany, int max,
            int replicated, long live, string oldest);

        [LoggerMessage(EventId = 5103, EventName = nameof(RetentionPartitionTooManyLiveJobs), Level = LogLevel.Warning,
            Message = "PgBolt retention: jobs partition {Day} holds {Live} live jobs, more than RetentionCompactionMaxLiveJobs ({Max}); it is not compacted and keeps its whole disk space until they finish (overdue by {Overdue} days). Run, cancel or delete these jobs, or raise the limit.")]
        internal static partial void RetentionPartitionTooManyLiveJobs(ILogger logger, string day, string live, int max, int overdue);

        [LoggerMessage(EventId = 5104, EventName = nameof(RetentionCompactionSkippedReplication), Level = LogLevel.Warning,
            Message = "PgBolt retention: compaction of {Count} pinned jobs partitions is skipped because jobs is in a logical replication publication; they keep their disk space until their live jobs finish (oldest day {Oldest}).")]
        internal static partial void RetentionCompactionSkippedReplication(ILogger logger, int count, string oldest);

        [LoggerMessage(EventId = 5105, EventName = nameof(RetentionTooManyAttachedPartitions), Level = LogLevel.Warning,
            Message = "PgBolt retention: {Attached} jobs partitions are attached, normally {Normal}; days pinned by live jobs stay attached and slow down dequeue planning.")]
        internal static partial void RetentionTooManyAttachedPartitions(ILogger logger, int attached, int normal);

        [LoggerMessage(EventId = 5106, EventName = nameof(RetentionHoldTimeout), Level = LogLevel.Warning,
            Message = "PgBolt retention: holding the lock on {Table} hit statement_timeout or idle_in_transaction_session_timeout ({Count} partitions deferred); the hot path waited up to the hold limit. Likely a slow disk or a process pause (GC).")]
        internal static partial void RetentionHoldTimeout(ILogger logger, string table, int count);

        // Level is chosen at the call site: Warning when overdue by a full day or more, Debug otherwise.
        [LoggerMessage(EventId = 5107, EventName = nameof(RetentionDeferredByLockTimeout),
            Message = "PgBolt retention: {Count} {Table} partitions were deferred by lock_timeout (overdue by up to {Overdue} days); long queries or a holder of the partition itself (autovacuum, direct query) block their removal.")]
        internal static partial void RetentionDeferredByLockTimeout(ILogger logger, LogLevel level, int count, string table, int overdue);

        [LoggerMessage(EventId = 5108, EventName = nameof(RetentionRemnantDropFailed), Level = LogLevel.Error,
            Message = "PgBolt retention: dropping the detached {Table} table of {Day} failed: {Error}; it will be retried as a remnant.")]
        internal static partial void RetentionRemnantDropFailed(ILogger logger, string table, string day, string? error);
    }
}
