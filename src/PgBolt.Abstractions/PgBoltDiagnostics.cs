namespace PgBolt;

/// <summary>
/// Names of the PgBolt trace source, <c>Meter</c>, and instruments. Subscribers such as OpenTelemetry use these names and histogram bucket
/// boundaries.
/// </summary>
public static class PgBoltDiagnostics
{
    /// <summary>Name of the OpenTelemetry <c>ActivitySource</c> emitted by PgBolt.</summary>
    public const string ActivitySourceName = "PgBolt";

    /// <summary>Name of the OpenTelemetry <c>Meter</c> emitted by PgBolt.</summary>
    public const string MeterName = "PgBolt";

    /// <summary>Names of per-pod and cluster-wide metric instruments.</summary>
    public static class Instruments
    {
        /// <summary>Counter of jobs enqueued by clients.</summary>
        public const string JobEnqueued = "pgbolt.job.enqueued";

        /// <summary>Counter of recurring schedules fired.</summary>
        public const string RecurringFired = "pgbolt.recurring.fired";

        /// <summary>Histogram of job execution duration in seconds.</summary>
        public const string JobDuration = "pgbolt.job.duration";

        /// <summary>Histogram of time jobs waited in queue before execution, in seconds.</summary>
        public const string JobWaitTime = "pgbolt.job.wait_time";

        /// <summary>Counter of job completion outcomes dropped before persistence.</summary>
        public const string JobOutcomeDropped = "pgbolt.job.outcome.dropped";

        /// <summary>Gauge of currently executing worker slots.</summary>
        public const string WorkerActive = "pgbolt.worker.active";

        /// <summary>Gauge of total configured worker capacity.</summary>
        public const string WorkerCapacity = "pgbolt.worker.capacity";

        /// <summary>Counter of storage errors encountered by workers or maintenance loops.</summary>
        public const string StorageErrors = "pgbolt.storage.errors";

        /// <summary>Counter of maintenance loop executions.</summary>
        public const string MaintenanceRuns = "pgbolt.maintenance.runs";

        /// <summary>Histogram of maintenance loop execution duration in seconds.</summary>
        public const string MaintenanceDuration = "pgbolt.maintenance.duration";

        /// <summary>Counter of retention deletions deferred due to lock timeouts or dependencies.</summary>
        public const string RetentionDeferred = "pgbolt.retention.deferred";

        /// <summary>Gauge of jobs per queue across the cluster.</summary>
        public const string ClusterQueueJobs = "pgbolt.cluster.queue.jobs";

        /// <summary>Gauge of age of the oldest ready job per queue, in seconds.</summary>
        public const string ClusterQueueOldestReadyAge = "pgbolt.cluster.queue.oldest_ready_age";

        /// <summary>Gauge of effective concurrency limit per queue.</summary>
        public const string ClusterQueueLimit = "pgbolt.cluster.queue.limit";

        /// <summary>Gauge of estimated dead tuples per PgBolt table.</summary>
        public const string ClusterTableDeadTuples = "pgbolt.cluster.table.dead_tuples";

        /// <summary>Gauge of disk size in bytes per PgBolt table.</summary>
        public const string ClusterTableSize = "pgbolt.cluster.table.size";

        /// <summary>Counter of transient storage retries performed.</summary>
        public const string StorageRetries = "pgbolt.storage.retries";

        /// <summary>Counter of client-side errors encountered during enqueue or control operations.</summary>
        public const string ClientErrors = "pgbolt.client.errors";

        /// <summary>Histogram of client enqueue latency in seconds.</summary>
        public const string ClientEnqueueDuration = "pgbolt.client.enqueue.duration";

        /// <summary>Observable gauge of currently running jobs that have ignored cooperative cancellation signals.</summary>
        public const string JobIgnoredCancellations = "pgbolt.job.ignored_cancellations";

        /// <summary>Gauge of workflow resolver lag in seconds.</summary>
        public const string ResolverLag = "pgbolt.resolver.lag";

        /// <summary>Counter of recurring scheduler events.</summary>
        public const string RecurringEvents = "pgbolt.recurring.events";

        /// <summary>Observable gauge indicating whether a server has lost its lease heartbeat (1 = lost, 0 = healthy).</summary>
        public const string LeaseHeartbeatLost = "pgbolt.lease.heartbeat_lost";

        /// <summary>Gauge of pre-created future partition horizon in days.</summary>
        public const string PartitionsHorizonDays = "pgbolt.partitions.horizon_days";

        /// <summary>Gauge indicating whether today's partition is missing (1 = missing, 0 = present).</summary>
        public const string PartitionsTodayMissing = "pgbolt.partitions.today_missing";

        /// <summary>Gauge of currently attached job partitions tracked by retention.</summary>
        public const string RetentionAttachedPartitions = "pgbolt.retention.attached_partitions";

        /// <summary>Gauge of currently attached job event partitions tracked by retention.</summary>
        public const string RetentionAttachedEventPartitions = "pgbolt.retention.attached_event_partitions";

        /// <summary>Gauge of partitions currently pinned and ineligible for detachment.</summary>
        public const string RetentionPinnedPartitions = "pgbolt.retention.pinned_partitions";

        /// <summary>Gauge of pending items buffered in the completion sink.</summary>
        public const string CompletionSinkPending = "pgbolt.completion_sink.pending";
    }

    /// <summary>Histogram bucket boundaries in seconds.</summary>
    public static class HistogramBuckets
    {
        /// <summary>Recommended bucket boundaries in seconds for job duration and wait time histograms.</summary>
        public static IReadOnlyList<double> Job { get; } = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600];

        /// <summary>Recommended bucket boundaries in seconds for maintenance duration histograms.</summary>
        public static IReadOnlyList<double> Maintenance { get; } = [0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300];
    }
}
