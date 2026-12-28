namespace PgBolt;

/// <summary>
/// Names of the PgBolt trace source, <c>Meter</c>, and instruments. Subscribers such as OpenTelemetry use these names and histogram bucket
/// boundaries.
/// </summary>
public static class PgBoltDiagnostics
{
    public const string ActivitySourceName = "PgBolt";
    public const string MeterName = "PgBolt";

    /// <summary>Names of per-pod and cluster-wide metric instruments.</summary>
    public static class Instruments
    {
        public const string JobEnqueued = "pgbolt.job.enqueued";
        public const string RecurringFired = "pgbolt.recurring.fired";
        public const string JobDuration = "pgbolt.job.duration";
        public const string JobWaitTime = "pgbolt.job.wait_time";
        public const string JobOutcomeDropped = "pgbolt.job.outcome.dropped";
        public const string WorkerActive = "pgbolt.worker.active";
        public const string WorkerCapacity = "pgbolt.worker.capacity";
        public const string StorageErrors = "pgbolt.storage.errors";
        public const string MaintenanceRuns = "pgbolt.maintenance.runs";
        public const string MaintenanceDuration = "pgbolt.maintenance.duration";
        public const string RetentionDeferred = "pgbolt.retention.deferred";
        public const string ClusterQueueJobs = "pgbolt.cluster.queue.jobs";
        public const string ClusterQueueOldestReadyAge = "pgbolt.cluster.queue.oldest_ready_age";
        public const string ClusterQueueLimit = "pgbolt.cluster.queue.limit";
        public const string ClusterTableDeadTuples = "pgbolt.cluster.table.dead_tuples";
        public const string ClusterTableSize = "pgbolt.cluster.table.size";
        public const string StorageRetries = "pgbolt.storage.retries";
        public const string ClientErrors = "pgbolt.client.errors";
        public const string ClientEnqueueDuration = "pgbolt.client.enqueue.duration";
        public const string JobIgnoredCancellations = "pgbolt.job.ignored_cancellations";
        public const string ResolverLag = "pgbolt.resolver.lag";
        public const string RecurringEvents = "pgbolt.recurring.events";
        public const string LeaseHeartbeatLost = "pgbolt.lease.heartbeat_lost";
        public const string PartitionsHorizonDays = "pgbolt.partitions.horizon_days";
        public const string PartitionsTodayMissing = "pgbolt.partitions.today_missing";
        public const string RetentionAttachedPartitions = "pgbolt.retention.attached_partitions";
        public const string RetentionPinnedPartitions = "pgbolt.retention.pinned_partitions";
        public const string CompletionSinkPending = "pgbolt.completion_sink.pending";
    }

    /// <summary>Histogram bucket boundaries in seconds.</summary>
    public static class HistogramBuckets
    {
        public static IReadOnlyList<double> Job { get; } = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600];
        public static IReadOnlyList<double> Maintenance { get; } = [0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300];
    }
}
