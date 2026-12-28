using System.Diagnostics;
using System.Diagnostics.Metrics;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Storage;
using static PgBolt.Postgres.Diagnostics.PgBoltTelemetry;
using I = PgBolt.PgBoltDiagnostics.Instruments;

namespace PgBolt.Server.Runtime;

/// <summary>Values of the <c>pgbolt.drop.reason</c> tag.</summary>
internal static class DropReasons
{
    public const string LeaseLost = "lease_lost";
    public const string Abandoned = "abandoned";
    public const string Stopped = "stopped";
    public const string SendTimeout = "send_timeout";
}

/// <summary>Values of the <c>pgbolt.maintenance.result</c> tag.</summary>
internal static class MaintenanceResults
{
    public const string Ok = "ok";
    public const string Error = "error";
    /// <summary>The task returned an error without throwing, for example lock_timeout during partition maintenance.</summary>
    public const string Deferred = "deferred";
    /// <summary>Today's UTC partitions are missing.</summary>
    public const string TodayMissing = "today_missing";
}

/// <summary>Values of the <c>pgbolt.recurring.event.kind</c> tag.</summary>
internal static class RecurringEventKinds
{
    public const string Misfire = "misfire";
    public const string Error = "error";
    public const string OverlapSkipped = "overlap_skipped";
    public const string Exhausted = "exhausted";
}

/// <summary>Values of the <c>pgbolt.storage.operation</c> tag. Maintenance loop iteration exceptions use the loop name.</summary>
internal static class StorageOperations
{
    public const string Dequeue = "dequeue";
    public const string Ack = "ack";
    public const string Outcome = "outcome";
    public const string Heartbeat = "heartbeat";
    public const string Settings = "settings";
    public const string StatsFlush = "stats_flush";
    public const string StatsRead = "stats_read";
    public const string TableStatsRead = "table_stats_read";
}

/// <summary>
/// Server metrics. Guarded synchronous recording logs event 8001 on listener failure and allows the caller to continue.
/// Observable instruments are created once. Their callbacks enumerate registered virtual servers via a lock-free
/// copy-on-write snapshot and read only in-memory state. Only pods with at least one registered server publish cluster
/// gauges.
/// </summary>
internal sealed class PgBoltMetrics
{
    private readonly PgBoltInstrumentation _instrumentation;
    private readonly ClusterQueueStats _cluster;
    private readonly ClusterTableStats _tables;
    private readonly Lock _lock = new();
    private ServerSource[] _servers = [];
    private readonly Histogram<double> _jobDuration;
    private readonly Histogram<double> _jobWaitTime;
    private readonly Histogram<double> _maintenanceDuration;
    private readonly Counter<long> _dropped;
    private readonly Counter<long> _storageErrors;
    private readonly Counter<long> _maintenanceRuns;
    private readonly Counter<long> _recurringFired;
    private readonly Counter<long> _recurringEvents;
    private readonly Counter<long> _retentionDeferred;
    private long _resolverLagBits = BitConverter.DoubleToInt64Bits(double.NaN);
    private int _resolverLagUpdated;
    private long _resolverLagUpdatedAt;
    private int _todayPartitionsMissing;
    private int _partitionsHorizonDays = -1;
    private int _partitionsUpdated;
    private long _partitionsUpdatedAt;
    private int _attachedPartitions = -1;
    private int _attachedEventPartitions = -1;
    private int _pinnedPartitions = -1;
    private int _retentionUpdated;
    private long _retentionUpdatedAt;

    public PgBoltMetrics(PgBoltInstrumentation instrumentation, ClusterQueueStats cluster, ClusterTableStats tables)
    {
        _instrumentation = instrumentation;
        _cluster = cluster;
        _tables = tables;
        var meter = instrumentation.Meter;
        var jobBuckets = new InstrumentAdvice<double> { HistogramBucketBoundaries = PgBoltDiagnostics.HistogramBuckets.Job };
        _jobDuration = meter.CreateHistogram(I.JobDuration, "s", null, null, jobBuckets);
        _jobWaitTime = meter.CreateHistogram(I.JobWaitTime, "s", null, null, jobBuckets);
        _maintenanceDuration = meter.CreateHistogram(I.MaintenanceDuration, "s", null, null,
            new InstrumentAdvice<double> { HistogramBucketBoundaries = PgBoltDiagnostics.HistogramBuckets.Maintenance });
        _dropped = meter.CreateCounter<long>(I.JobOutcomeDropped, "{job}");
        _storageErrors = meter.CreateCounter<long>(I.StorageErrors, "{error}");
        _maintenanceRuns = meter.CreateCounter<long>(I.MaintenanceRuns, "{run}");
        _recurringFired = meter.CreateCounter<long>(I.RecurringFired, "{job}");
        _recurringEvents = meter.CreateCounter<long>(I.RecurringEvents, "{event}");
        _retentionDeferred = meter.CreateCounter<long>(I.RetentionDeferred, "{partition}");

        meter.CreateObservableUpDownCounter(I.WorkerActive, () => Observe(WorkerActive), "{worker}");
        meter.CreateObservableUpDownCounter(I.WorkerCapacity, () => Observe(WorkerCapacity), "{worker}");
        meter.CreateObservableGauge(I.ClusterQueueJobs, () => Observe(ClusterJobs), "{job}");
        meter.CreateObservableGauge(I.ClusterQueueOldestReadyAge, () => Observe(OldestReadyAge), "s");
        meter.CreateObservableGauge(I.ClusterQueueLimit, () => Observe(Limits), "{worker}");
        meter.CreateObservableGauge(I.ClusterTableDeadTuples, () => Observe(_ => TableMeasurements(r => r.DeadTuples)), "{tuple}");
        meter.CreateObservableGauge(I.ClusterTableSize, () => Observe(_ => TableMeasurements(r => r.SizeBytes)), "By");
        meter.CreateObservableGauge(I.JobIgnoredCancellations, () => Observe(IgnoredCancellations), "{job}");
        meter.CreateObservableGauge(I.LeaseHeartbeatLost, () => Observe(HeartbeatLostGauge), "1");
        meter.CreateObservableGauge(I.CompletionSinkPending, () => Observe(CompletionSinkPendingGauge), "{job}");
        meter.CreateObservableGauge(I.ResolverLag, ObserveResolverLag, "s");
        meter.CreateObservableGauge(I.PartitionsTodayMissing, ObserveTodayPartitionsMissing, "1");
        meter.CreateObservableGauge(I.PartitionsHorizonDays, ObservePartitionsHorizonDays, "d");
        meter.CreateObservableGauge(I.RetentionAttachedPartitions, ObserveAttachedPartitions, "{partition}");
        meter.CreateObservableGauge(I.RetentionAttachedEventPartitions, ObserveAttachedEventPartitions, "{partition}");
        meter.CreateObservableGauge(I.RetentionPinnedPartitions, ObservePinnedPartitions, "{partition}");
    }

    /// <summary>Shared telemetry failure reporting for components that use both metrics and spans.</summary>
    public PgBoltInstrumentation Instrumentation => _instrumentation;

    internal bool TodayPartitionsMissing =>
        IsPartitionsFresh() && Volatile.Read(ref _todayPartitionsMissing) != 0;

    internal int? PartitionsHorizonDays =>
        IsPartitionsFresh() && Volatile.Read(ref _partitionsHorizonDays) is var d && d >= 0 ? d : null;

    internal void SetResolverLag(double seconds)
    {
        Volatile.Write(ref _resolverLagBits, BitConverter.DoubleToInt64Bits(Math.Max(0, seconds)));
        Volatile.Write(ref _resolverLagUpdatedAt, _cluster.Clock.Now);
        Volatile.Write(ref _resolverLagUpdated, 1);
    }

    internal void SetPartitionsStatus(bool todayPresent, int horizonDays)
    {
        Volatile.Write(ref _partitionsUpdatedAt, _cluster.Clock.Now);
        Volatile.Write(ref _partitionsHorizonDays, horizonDays);
        Volatile.Write(ref _todayPartitionsMissing, todayPresent ? 0 : 1);
        Volatile.Write(ref _partitionsUpdated, 1);
    }

    internal void ClearPartitionsStatusIfMissing(TimeSpan minAge)
    {
        if (Volatile.Read(ref _todayPartitionsMissing) != 0
            && _cluster.Clock.Elapsed(Volatile.Read(ref _partitionsUpdatedAt)) >= minAge)
        {
            Volatile.Write(ref _todayPartitionsMissing, 0);
            Volatile.Write(ref _partitionsHorizonDays, -1);
            Volatile.Write(ref _partitionsUpdated, 0);
        }
    }

    internal void SetRetentionPartitions(int attachedPartitions, int pinnedPartitions, int attachedEventPartitions = -1)
    {
        Volatile.Write(ref _attachedPartitions, attachedPartitions);
        Volatile.Write(ref _pinnedPartitions, pinnedPartitions);
        Volatile.Write(ref _attachedEventPartitions, attachedEventPartitions);
        Volatile.Write(ref _retentionUpdatedAt, _cluster.Clock.Now);
        Volatile.Write(ref _retentionUpdated, 1);
    }

    private bool IsResolverLagFresh()
    {
        if (Volatile.Read(ref _resolverLagUpdated) == 0)
        {
            return false;
        }
        var ttl = TimeSpan.FromTicks(Math.Max(
            Math.Max(
                4 * _cluster.Options.StatsSnapshotInterval.Ticks,
                2 * _cluster.Options.ResolverInterval.Ticks),
            2 * ProcessingMaintenance.ResolverLagCheckInterval.Ticks));
        return _cluster.Clock.Elapsed(Volatile.Read(ref _resolverLagUpdatedAt)) <= ttl;
    }

    private bool IsPartitionsFresh() =>
        Volatile.Read(ref _partitionsUpdated) != 0
        && _cluster.Clock.Elapsed(Volatile.Read(ref _partitionsUpdatedAt)) <= _cluster.Options.PartitionsInterval * 2;

    private bool IsRetentionFresh() =>
        Volatile.Read(ref _retentionUpdated) != 0
        && _cluster.Clock.Elapsed(Volatile.Read(ref _retentionUpdatedAt)) <= _cluster.Options.RetentionInterval * 2;

    /// <summary>Value of the <c>pgbolt.job.outcome</c> tag.</summary>
    public static string OutcomeName(JobOutcome outcome) => outcome switch
    {
        JobOutcome.Ack => "succeeded",
        JobOutcome.Retry => "retry",
        JobOutcome.Fail => "failed",
        JobOutcome.ConfirmCancel => "cancelled",
        JobOutcome.Release => "released",
        _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome, null),
    };

    public void RecurringEvent(string kind)
    {
        if (!_recurringEvents.Enabled)
        {
            return;
        }
        GuardedInstruments.Add(_recurringEvents, 1,
            new TagList { { "pgbolt.recurring.event.kind", kind } }, _instrumentation);
    }

    public void JobDuration(string queue, string jobType, string outcome, TimeSpan duration)
    {
        if (!_jobDuration.Enabled)
        {
            return;
        }
        GuardedInstruments.Record(_jobDuration, duration.TotalSeconds,
            new TagList { { Attr.Queue, queue }, { Attr.JobType, jobType }, { Attr.JobOutcome, outcome } }, _instrumentation);
    }

    public void JobWaitTime(string queue, string jobType, double seconds)
    {
        if (!_jobWaitTime.Enabled)
        {
            return;
        }
        GuardedInstruments.Record(_jobWaitTime, seconds,
            new TagList { { Attr.Queue, queue }, { Attr.JobType, jobType } }, _instrumentation);
    }

    public void OutcomeDropped(string queue, string reason, int count = 1)
    {
        if (!_dropped.Enabled)
        {
            return;
        }
        GuardedInstruments.Add(_dropped, count,
            new TagList { { Attr.Queue, queue }, { Attr.DropReason, reason } }, _instrumentation);
    }

    /// <param name="operation">A <see cref="StorageOperations"/> constant or maintenance loop name.</param>
    public void StorageError(string operation)
    {
        if (!_storageErrors.Enabled)
        {
            return;
        }
        GuardedInstruments.Add(_storageErrors, 1,
            new TagList { { Attr.StorageOperation, operation } }, _instrumentation);
    }

    public void MaintenanceRun(string task, string result, TimeSpan duration)
    {
        if (_maintenanceRuns.Enabled)
        {
            GuardedInstruments.Add(_maintenanceRuns, 1,
                new TagList { { Attr.MaintenanceTask, task }, { Attr.MaintenanceResult, result } }, _instrumentation);
        }
        if (_maintenanceDuration.Enabled)
        {
            GuardedInstruments.Record(_maintenanceDuration, duration.TotalSeconds,
                new TagList { { Attr.MaintenanceTask, task } }, _instrumentation);
        }
    }

    public void RecurringFired(int count)
    {
        if (!_recurringFired.Enabled)
        {
            return;
        }
        GuardedInstruments.Add(_recurringFired, count, default, _instrumentation);
    }

    public void RetentionDeferred(string reason, int count)
    {
        if (!_retentionDeferred.Enabled)
        {
            return;
        }
        GuardedInstruments.Add(_retentionDeferred, count,
            new TagList { { Attr.RetentionReason, reason } }, _instrumentation);
    }

    /// <summary>
    /// Provides observable metrics for a virtual server until the returned registration's <c>Dispose</c> is called. Reads
    /// <paramref name="settings"/> from the first registered server because all servers in the process share one queue
    /// settings cache.
    /// </summary>
    public IDisposable RegisterServer(string serverName, SlotAllocator slots, int capacity, IReadOnlyList<string> queues,
        Func<QueueSettingsSnapshot> settings,
        Func<bool>? heartbeatLost = null,
        Func<int>? ignoredCancellations = null,
        Func<int>? completionSinkPending = null)
    {
        var source = new ServerSource(this, serverName, slots, capacity, [.. queues], settings,
            heartbeatLost, ignoredCancellations, completionSinkPending);
        lock (_lock)
        {
            var current = _servers;
            var next = new ServerSource[current.Length + 1];
            current.CopyTo(next, 0);
            next[current.Length] = source;
            Volatile.Write(ref _servers, next);
        }
        return source;
    }

    /// <summary>
    /// On callback failure, logs event 8002 and returns an empty sequence so the metrics collector can continue.
    /// </summary>
    private IEnumerable<Measurement<T>> Observe<T>(Func<ServerSource[], List<Measurement<T>>> collect) where T : struct
    {
        try
        {
            var servers = Volatile.Read(ref _servers);
            return servers.Length == 0 ? [] : collect(servers);
        }
        catch (Exception e)
        {
            _instrumentation.ReportCallbackFailure(e);
            return [];
        }
    }

    private static List<Measurement<int>> WorkerActive(ServerSource[] servers)
    {
        var result = new List<Measurement<int>>();
        foreach (var server in servers)
            foreach (var queue in server.Queues)
                result.Add(new(server.Slots.InUse(queue), new TagList { { Attr.ServerName, server.Name }, { Attr.Queue, queue } }));
        return result;
    }

    private static List<Measurement<int>> WorkerCapacity(ServerSource[] servers) =>
        [.. servers.Select(s => new Measurement<int>(s.Capacity, new TagList { { Attr.ServerName, s.Name } }))];

    /// <summary>
    /// Reports four states per distinct known queue, combining this pod's server queues with snapshot rows. A queue
    /// missing from a fresh snapshot has zero counts. A stale snapshot produces no series, distinguishing it from an idle
    /// queue.
    /// </summary>
    private List<Measurement<long>> ClusterJobs(ServerSource[] servers)
    {
        if (!_cluster.TryGetFresh(out var rows))
            return [];
        var known = new Dictionary<string, QueueStatsRow?>(StringComparer.Ordinal);
        foreach (var server in servers)
            foreach (var queue in server.Queues)
                known.TryAdd(queue, null);
        foreach (var row in rows)
            known[row.Queue] = row;

        var result = new List<Measurement<long>>(known.Count * 4);
        foreach (var (queue, row) in known)
        {
            result.Add(Jobs(row?.Scheduled ?? 0, queue, "scheduled"));
            result.Add(Jobs(row?.Enqueued ?? 0, queue, "enqueued"));
            result.Add(Jobs(row?.Processing ?? 0, queue, "processing"));
            result.Add(Jobs(row?.Awaiting ?? 0, queue, "awaiting"));
        }
        return result;

        static Measurement<long> Jobs(long value, string queue, string state) =>
            new(value, new TagList { { Attr.Queue, queue }, { Attr.JobState, state } });
    }

    private List<Measurement<double>> OldestReadyAge(ServerSource[] _) =>
        _cluster.TryGetFresh(out var rows)
            ? [.. rows.Where(r => r.OldestReadySeconds is not null)
                .Select(r => new Measurement<double>(r.OldestReadySeconds!.Value, new TagList { { Attr.Queue, r.Queue } }))]
            : [];

    private List<Measurement<long>> TableMeasurements(Func<TableStatsRow, long> value) =>
        _tables.TryGetFresh(out var rows)
            ? [.. rows.Select(r => new Measurement<long>(value(r), new TagList { { Attr.Table, r.Table } }))]
            : [];

    private static List<Measurement<int>> Limits(ServerSource[] servers) =>
        [.. servers[0].Settings().Limits.Select(l => new Measurement<int>(l.Value, new TagList { { Attr.Queue, l.Key } }))];

    private static List<Measurement<int>> IgnoredCancellations(ServerSource[] servers)
    {
        var result = new List<Measurement<int>>(servers.Length);
        foreach (var s in servers)
        {
            if (s.IgnoredCancellations is { } read)
            {
                result.Add(new(read(), new KeyValuePair<string, object?>(Attr.ServerName, s.Name)));
            }
        }
        return result;
    }

    private static List<Measurement<int>> HeartbeatLostGauge(ServerSource[] servers)
    {
        var result = new List<Measurement<int>>(servers.Length);
        foreach (var s in servers)
        {
            if (s.HeartbeatLost is { } read)
            {
                result.Add(new(read() ? 1 : 0, new KeyValuePair<string, object?>(Attr.ServerName, s.Name)));
            }
        }
        return result;
    }

    private static List<Measurement<int>> CompletionSinkPendingGauge(ServerSource[] servers)
    {
        var result = new List<Measurement<int>>(servers.Length);
        foreach (var s in servers)
        {
            if (s.CompletionSinkPending is { } read)
            {
                result.Add(new(read(), new KeyValuePair<string, object?>(Attr.ServerName, s.Name)));
            }
        }
        return result;
    }

    private IEnumerable<Measurement<double>> ObserveResolverLag()
    {
        if (Volatile.Read(ref _servers).Length == 0 || !IsResolverLagFresh())
        {
            return [];
        }
        var value = BitConverter.Int64BitsToDouble(Volatile.Read(ref _resolverLagBits));
        return double.IsNaN(value) ? [] : [new Measurement<double>(value)];
    }

    private IEnumerable<Measurement<int>> ObserveTodayPartitionsMissing() =>
        Volatile.Read(ref _servers).Length == 0 || !IsPartitionsFresh() || Volatile.Read(ref _partitionsHorizonDays) < 0
            ? []
            : [new Measurement<int>(Volatile.Read(ref _todayPartitionsMissing))];

    private IEnumerable<Measurement<int>> ObservePartitionsHorizonDays()
    {
        if (Volatile.Read(ref _servers).Length == 0 || !IsPartitionsFresh())
        {
            return [];
        }
        var days = Volatile.Read(ref _partitionsHorizonDays);
        return days < 0 ? [] : [new Measurement<int>(days)];
    }

    private IEnumerable<Measurement<int>> ObserveAttachedPartitions()
    {
        if (Volatile.Read(ref _servers).Length == 0 || !IsRetentionFresh())
        {
            return [];
        }
        var count = Volatile.Read(ref _attachedPartitions);
        return count < 0 ? [] : [new Measurement<int>(count)];
    }

    private IEnumerable<Measurement<int>> ObserveAttachedEventPartitions()
    {
        if (Volatile.Read(ref _servers).Length == 0 || !IsRetentionFresh())
        {
            return [];
        }
        var count = Volatile.Read(ref _attachedEventPartitions);
        return count < 0 ? [] : [new Measurement<int>(count)];
    }

    private IEnumerable<Measurement<int>> ObservePinnedPartitions()
    {
        if (Volatile.Read(ref _servers).Length == 0 || !IsRetentionFresh())
        {
            return [];
        }
        var count = Volatile.Read(ref _pinnedPartitions);
        return count < 0 ? [] : [new Measurement<int>(count)];
    }

    private sealed class ServerSource(PgBoltMetrics owner, string name, SlotAllocator slots, int capacity, string[] queues,
        Func<QueueSettingsSnapshot> settings,
        Func<bool>? heartbeatLost,
        Func<int>? ignoredCancellations,
        Func<int>? completionSinkPending) : IDisposable
    {
        public string Name { get; } = name;
        public SlotAllocator Slots { get; } = slots;
        public int Capacity { get; } = capacity;
        public string[] Queues { get; } = queues;
        public Func<QueueSettingsSnapshot> Settings { get; } = settings;
        public Func<bool>? HeartbeatLost { get; } = heartbeatLost;
        public Func<int>? IgnoredCancellations { get; } = ignoredCancellations;
        public Func<int>? CompletionSinkPending { get; } = completionSinkPending;

        public void Dispose()
        {
            lock (owner._lock)
            {
                var current = owner._servers;
                var index = Array.IndexOf(current, this);
                if (index < 0)
                {
                    return;
                }

                if (current.Length == 1)
                {
                    Volatile.Write(ref owner._servers, []);
                    return;
                }

                var next = new ServerSource[current.Length - 1];
                current.AsSpan(0, index).CopyTo(next);
                current.AsSpan(index + 1).CopyTo(next.AsSpan(index));
                Volatile.Write(ref owner._servers, next);
            }
        }
    }
}
