using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace PgBolt.Testing.Fakes;

/// <summary>Record of a manual trigger executed through <see cref="FakeRecurringJobManager"/>.</summary>
/// <param name="Id">Recurring schedule identifier.</param>
/// <param name="JobName">Registered job type name.</param>
/// <param name="JobId">Generated job identifier for the triggered occurrence.</param>
/// <param name="Args">Effective JSON arguments payload used for the trigger.</param>
/// <param name="Queue">Effective queue name, or null when using the job default.</param>
/// <param name="Priority">Effective priority override, or null when using the job default.</param>
/// <param name="TriggeredAt">UTC timestamp when the manual trigger was executed.</param>
public sealed record TriggeredRecurringJob(
    string Id,
    string JobName,
    JobId JobId,
    JsonElement Args,
    string? Queue,
    short? Priority,
    DateTimeOffset TriggeredAt);

/// <summary>Thread-safe, in-memory <see cref="IRecurringJobManager"/> for unit-testing without PostgreSQL.</summary>
public sealed class FakeRecurringJobManager : IRecurringJobManager
{
    private static readonly TimeSpan MaxCatchUpWindow = TimeSpan.FromDays(366);

    private readonly Lock _gate = new();
    private readonly TimeProvider _time;
    private readonly JsonSerializerOptions? _jsonOptions;
    private readonly Dictionary<string, RecurringEntry> _jobs = new(StringComparer.Ordinal);
    private readonly List<TriggeredRecurringJob> _triggered = [];

    /// <summary>Initializes a new <see cref="FakeRecurringJobManager"/> instance.</summary>
    /// <param name="time">Optional clock source; defaults to <see cref="TimeProvider.System"/>.</param>
    /// <param name="jsonOptions">Optional JSON serializer options overriding static job metadata.</param>
    public FakeRecurringJobManager(TimeProvider? time = null, JsonSerializerOptions? jsonOptions = null)
    {
        _time = time ?? TimeProvider.System;
        _jsonOptions = jsonOptions;
    }

    /// <summary>All manual triggers executed since creation or the last <see cref="Clear"/>.</summary>
    public IReadOnlyList<TriggeredRecurringJob> Triggered
    {
        get
        {
            lock (_gate)
            {
                return _triggered.Count == 0 ? [] : _triggered.ToArray();
            }
        }
    }

    /// <inheritdoc />
    public ValueTask AddOrUpdateAsync<TArgs>(
        string id,
        string cron,
        TArgs args,
        RecurringJobOptions? options = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var (jobName, jsonArgs) = DescribeAndSerialize(args);
        UpsertCore(id, jobName, cron, jsonArgs, options);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask AddOrUpdateAsync(
        string id,
        string jobName,
        string cron,
        JsonElement args,
        RecurringJobOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(jobName);
        ct.ThrowIfCancellationRequested();
        var cloned = args.ValueKind == JsonValueKind.Undefined ? FakeJobClient.EmptyJsonObject : args.Clone();
        UpsertCore(id, jobName, cron, cloned, options);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<bool> RemoveAsync(string id, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var entry))
            {
                return ValueTask.FromResult(false);
            }

            if (entry.Owner is not null)
            {
                throw new InvalidOperationException($"Recurring job '{id}' is owned by '{entry.Owner}' and cannot be removed via API.");
            }

            _jobs.Remove(id);
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> PauseAsync(string id, CancellationToken ct = default) =>
        PauseAsync(id, actor: null, ct);

    /// <inheritdoc />
    public ValueTask<bool> PauseAsync(string id, string? actor, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var entry))
            {
                return ValueTask.FromResult(false);
            }

            var now = _time.GetUtcNow();
            entry.Paused = true;
            entry.PausedAt = now;
            entry.PausedBy = actor;
            entry.UpdatedAt = now;
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> ResumeAsync(string id, CancellationToken ct = default) =>
        ResumeAsync(id, actor: null, ct);

    /// <inheritdoc />
    public ValueTask<bool> ResumeAsync(string id, string? actor, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var entry))
            {
                return ValueTask.FromResult(false);
            }

            entry.Paused = false;
            entry.PausedAt = null;
            entry.PausedBy = null;
            entry.UpdatedAt = _time.GetUtcNow();
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<EnqueueResult?> TriggerAsync(string id, CancellationToken ct = default) =>
        TriggerAsync(id, argsOverride: null, queueOverride: null, priorityOverride: null, ct);

    /// <inheritdoc />
    public ValueTask<EnqueueResult?> TriggerAsync(
        string id,
        JsonElement? argsOverride,
        string? queueOverride = null,
        short? priorityOverride = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var entry))
            {
                return ValueTask.FromResult<EnqueueResult?>(null);
            }

            var now = _time.GetUtcNow();
            var jobId = JobId.New();
            var effectiveArgs = argsOverride is { } ov && ov.ValueKind != JsonValueKind.Undefined
                ? ov.Clone()
                : entry.Args;
            var effectiveQueue = queueOverride ?? entry.Queue;
            var effectivePriority = priorityOverride ?? entry.Priority;

            entry.LastFireAt = now;
            entry.LastJobId = jobId;
            entry.UpdatedAt = now;

            _triggered.Add(new TriggeredRecurringJob(id, entry.JobName, jobId, effectiveArgs, effectiveQueue, effectivePriority, now));
            return ValueTask.FromResult<EnqueueResult?>(new EnqueueResult(jobId, Created: true));
        }
    }

    /// <inheritdoc />
    public ValueTask<RecurringJobInfo?> GetAsync(string id, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_jobs.TryGetValue(id, out var entry) ? entry.ToInfo() : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<RecurringJobInfo>> ListAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var keys = new List<string>(_jobs.Keys);
            keys.Sort(StringComparer.Ordinal);
            var result = new RecurringJobInfo[keys.Count];
            for (var i = 0; i < keys.Count; i++)
            {
                result[i] = _jobs[keys[i]].ToInfo();
            }

            return ValueTask.FromResult<IReadOnlyList<RecurringJobInfo>>(result);
        }
    }

    /// <summary>Clears all recurring jobs and recorded trigger history.</summary>
    public void Clear()
    {
        lock (_gate)
        {
            _jobs.Clear();
            _triggered.Clear();
        }
    }

    private void UpsertCore(string id, string jobName, string cron, JsonElement args, RecurringJobOptions? options)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);
        ArgumentException.ThrowIfNullOrWhiteSpace(cron);

        var opts = options ?? new RecurringJobOptions();
        if (!Enum.IsDefined(opts.Misfire))
        {
            throw new ArgumentOutOfRangeException(nameof(options), opts.Misfire, "Unknown MisfirePolicy value.");
        }

        if (!Enum.IsDefined(opts.Overlap))
        {
            throw new ArgumentOutOfRangeException(nameof(options), opts.Overlap, "Unknown OverlapPolicy value.");
        }

        if (opts.CatchUpWindow <= TimeSpan.Zero || opts.CatchUpWindow > MaxCatchUpWindow)
        {
            throw new ArgumentOutOfRangeException(nameof(options), opts.CatchUpWindow, "CatchUpWindow must be in (0, 366 days].");
        }

        if (opts.MaxAttempts < 1)
        {
            throw new ArgumentException("RecurringJobOptions.MaxAttempts must be >= 1.", nameof(options));
        }

        if (opts.Queue is { Length: 0 })
        {
            throw new ArgumentException("RecurringJobOptions.Queue must not be empty.", nameof(options));
        }

        FakeJobClient.ValidateRetryDelays(opts.RetryDelays, nameof(RecurringJobOptions), nameof(options));

        var delays = FakeJobClient.CopyDelays(opts.RetryDelays);
        var timeZoneId = (opts.TimeZone ?? TimeZoneInfo.Utc).Id;

        lock (_gate)
        {
            var now = _time.GetUtcNow();
            if (_jobs.TryGetValue(id, out var existing))
            {
                if (existing.Owner is not null)
                {
                    throw new InvalidOperationException($"Recurring job '{id}' is owned by '{existing.Owner}' and cannot be updated via API.");
                }

                existing.JobName = jobName;
                existing.Args = args;
                existing.Cron = cron;
                existing.TimeZone = timeZoneId;
                existing.Misfire = opts.Misfire;
                existing.CatchUpWindow = opts.CatchUpWindow;
                existing.Overlap = opts.Overlap;
                existing.Queue = opts.Queue;
                existing.Priority = opts.Priority;
                existing.MaxAttempts = opts.MaxAttempts;
                existing.RetryDelays = delays;
                existing.UpdatedAt = now;
                return;
            }

            _jobs.Add(id, new RecurringEntry(
                id,
                jobName,
                args,
                cron,
                timeZoneId,
                opts.Misfire,
                opts.CatchUpWindow,
                opts.Overlap,
                opts.Queue,
                opts.Priority,
                opts.MaxAttempts,
                delays,
                owner: null,
                now));
        }
    }

    private (string JobName, JsonElement JsonArgs) DescribeAndSerialize<TArgs>(TArgs args)
    {
        var hasMetadata = JobMetadata<TArgs>.TryGet(out var descriptor, out var metadataTypeInfo);
        var jobName = hasMetadata ? descriptor!.Name : typeof(TArgs).Name;

        // Explicit JsonSerializerOptions take precedence over static JobMetadata<TArgs>.TypeInfo.
        var typeInfo = ResolveTypeInfo(metadataTypeInfo);
        if (typeInfo is not null)
        {
            return (jobName, JsonSerializer.SerializeToElement(args, typeInfo));
        }

        if (args is JsonElement element && element.ValueKind != JsonValueKind.Undefined)
        {
            return (jobName, element.Clone());
        }

        return (jobName, FakeJobClient.EmptyJsonObject);
    }

    private JsonTypeInfo<TArgs>? ResolveTypeInfo<TArgs>(JsonTypeInfo<TArgs>? metadataTypeInfo)
    {
        if (_jsonOptions is not null && _jsonOptions.TryGetTypeInfo(typeof(TArgs), out var resolved))
        {
            return (JsonTypeInfo<TArgs>)resolved;
        }

        return metadataTypeInfo;
    }

    private sealed class RecurringEntry(
        string id,
        string jobName,
        JsonElement args,
        string cron,
        string timeZone,
        MisfirePolicy misfire,
        TimeSpan catchUpWindow,
        OverlapPolicy overlap,
        string? queue,
        short? priority,
        int? maxAttempts,
        IReadOnlyList<TimeSpan>? retryDelays,
        string? owner,
        DateTimeOffset createdAt)
    {
        public string Id { get; } = id;
        public string JobName { get; set; } = jobName;
        public JsonElement Args { get; set; } = args;
        public string Cron { get; set; } = cron;
        public string TimeZone { get; set; } = timeZone;
        public MisfirePolicy Misfire { get; set; } = misfire;
        public TimeSpan CatchUpWindow { get; set; } = catchUpWindow;
        public OverlapPolicy Overlap { get; set; } = overlap;
        public string? Queue { get; set; } = queue;
        public short? Priority { get; set; } = priority;
        public int? MaxAttempts { get; set; } = maxAttempts;
        public IReadOnlyList<TimeSpan>? RetryDelays { get; set; } = retryDelays;
        public string? Owner { get; } = owner;
        public bool Paused { get; set; }
        public DateTimeOffset? NextFireAt { get; set; }
        public DateTimeOffset? LastFireAt { get; set; }
        public JobId? LastJobId { get; set; }
        public string? LastError { get; set; }
        public DateTimeOffset CreatedAt { get; } = createdAt;
        public DateTimeOffset UpdatedAt { get; set; } = createdAt;
        public DateTimeOffset? PausedAt { get; set; }
        public string? PausedBy { get; set; }

        public RecurringJobInfo ToInfo() =>
            new(
                Id,
                JobName,
                Args,
                Cron,
                TimeZone,
                Misfire,
                CatchUpWindow,
                Overlap,
                Queue,
                Priority,
                MaxAttempts,
                RetryDelays,
                Owner,
                Paused,
                NextFireAt,
                LastFireAt,
                LastJobId,
                LastError,
                CreatedAt,
                UpdatedAt,
                PausedAt,
                PausedBy);
    }
}
