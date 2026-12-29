using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Storage;
using static PgBolt.Postgres.Diagnostics.PgBoltTelemetry;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Runs one job and classifies its outcome with a consumer span, logging scope and lifecycle events. Telemetry failures
/// preserve the outcome. Exceptions outside the telemetry guard propagate after the span and scope close.
/// </summary>
internal sealed partial class JobRunner
{
    private const int SmallIntCacheSize = 33;

    private static readonly object[] SmallInts = CreateSmallInts();

    private static readonly Func<JobExecutingContext, JobExecutorRegistration, ValueTask> InvokeExecutorForFilter =
        static (ctx, reg) => InvokeExecutor(reg, ctx.Services, ctx.ArgsUtf8, ctx.Job, ctx.CancellationToken);

    private readonly JobRegistry _registry;
    private readonly IServiceScopeFactory _scopes;
    private readonly FilterPipeline _filters;
    private readonly RetryDecider _retry;
    private readonly PgBoltServerOptions _options;
    private readonly MonoClock _clock;
    private readonly ILogger _jobLogger;
    private readonly ILogger _logger;
    private readonly PgBoltMetrics _metrics;
    private readonly PgBoltInstrumentation _instrumentation;
    private readonly string _serverName;
    private readonly IJobArgsRedactor? _redactor;
    private readonly ConcurrentDictionary<string, byte> _cappedTimeoutLogged = new(StringComparer.Ordinal);

    public JobRunner(JobRegistry registry, IServiceScopeFactory scopes, FilterPipeline filters, RetryDecider retry,
        PgBoltServerOptions options, MonoClock clock, ILoggerFactory loggers, PgBoltMetrics metrics, string serverName,
        IJobArgsRedactor? redactor = null)
    {
        _registry = registry;
        _scopes = scopes;
        _filters = filters;
        _retry = retry;
        _options = options;
        _clock = clock;
        _jobLogger = loggers.CreateLogger("PgBolt.Job");
        _logger = loggers.CreateLogger("PgBolt.Server");
        _metrics = metrics;
        _instrumentation = metrics.Instrumentation;
        _serverName = serverName;
        _redactor = redactor;
    }

    public async Task<JobOutcome> RunAsync(Execution execution, CancellationToken shutdown)
    {
        var job = execution.Job;
        // Shutdown arrived after the dispatcher check: job never ran; skip span and scope.
        if (shutdown.IsCancellationRequested || execution.FirstReason == CancelReason.Shutdown)
        {
            var released = JobOutcome.Release.RanFalse;
            LogOutcome(execution, CancelReason.None, released, null, TimeSpan.Zero);
            return released;
        }

        var startedAt = _clock.Now;
        var span = StartSpan(execution);
        var scope = BeginScope(execution);
        // Always close span and scope even if an exception escapes outside the telemetry guard.
        try
        {
            _metrics.JobWaitTime(execution.Queue, job.Type, job.WaitSeconds);
            try { Log.JobStarted(_jobLogger, job.Id, job.Type, job.Attempt, execution.Queue); }
            catch (Exception e) { _instrumentation.ReportFailure(e); }

            JobOutcome outcome;
            Exception? error = null;
            CancelReason reason;
            TimeSpan duration;
            if (!_registry.TryGet(job.Type, out var registration))
            {
                reason = execution.FirstReason;
                duration = _clock.Elapsed(startedAt);
                if (_options.UnknownJobBehavior == UnknownJobBehavior.Release)
                {
                    outcome = JobOutcome.Release.RanFalse;
                }
                else
                {
                    // Share the same exception instance across span, log, and RetryPolicy.
                    var notFound = new JobExecutorNotFoundException(job.Type);
                    error = notFound;
                    outcome = OutcomeClassifier.NoExecutor(execution, notFound, _retry, _redactor);
                }
            }
            else
            {
                // Skip registering on CancellationToken.None to avoid contention on a shared CTS.
                using var onShutdown = shutdown.CanBeCanceled
                    ? shutdown.Register(static s => ((Execution)s!).Cancel(CancelReason.Shutdown), execution)
                    : default;

                var timeout = TimeoutOf(registration.Descriptor);
                ITimer? timeoutTimer = null;
                var usingKeeperTimeout = false;
                if (timeout is { } t)
                {
                    if (execution.TrySetTimeout(_clock.Add(_clock.Now, t)))
                    {
                        usingKeeperTimeout = true;
                    }
                    else
                    {
                        timeoutTimer = _clock.Time.CreateTimer(static s => ((Execution)s!).Cancel(CancelReason.Timeout), execution, t, Timeout.InfiniteTimeSpan);
                    }
                }

                try
                {
                    await using var serviceScope = _scopes.CreateAsyncScope();
                    var context = new JobContext(
                        new JobId(job.Id),
                        job.Type,
                        job.Attempt,
                        job.MaxAttempts,
                        WorkflowCodes.ParentJob(job.Continuation, job.ParentId),
                        job.BatchId is { } batch ? new BatchId(batch) : null,
                        _jobLogger,
                        job.ScheduledAtUtc is { } scheduled ? new DateTimeOffset(scheduled, TimeSpan.Zero) : null,
                        job.RecurringId,
                        WorkflowCodes.ParentBatch(job.Continuation, job.ParentId),
                        queue: execution.Queue,
                        headers: job.Headers,
                        checkpointUtf8: job.CheckpointUtf8,
                        hooks: execution);
                    var argsUtf8 = job.ArgsUtf8;
                    var pipeline = _filters.ForJob(registration);
                    if (!pipeline.HasFilters)
                    {
                        await InvokeExecutor(registration, serviceScope.ServiceProvider, argsUtf8, context, execution.Token);
                    }
                    else
                    {
                        var executing = new JobExecutingContext(context, serviceScope.ServiceProvider, argsUtf8, execution.Token,
                            execution.Queue, registration.Descriptor);
                        await pipeline.InvokeAsync(executing, registration, InvokeExecutorForFilter);
                    }
                }
                catch (Exception e)
                {
                    error = e;
                }
                finally
                {
                    timeoutTimer?.Dispose();
                    if (usingKeeperTimeout)
                    {
                        execution.ClearTimeout();
                    }
                }
                // Capture reason and duration before classification so user RetryPolicy time is excluded from attempt
                // duration and late cancellations do not alter the classified reason.
                reason = execution.FirstReason;
                duration = _clock.Elapsed(startedAt);
                outcome = OutcomeClassifier.Classify(execution, reason, error, _retry, timeout, _redactor);
            }

            // Record outcome while the span is current and the logging scope is open.
            if (span is not null)
                TagOutcome(span, reason, outcome, error);
            _metrics.JobDuration(execution.Queue, job.Type, PgBoltMetrics.OutcomeName(outcome), duration);
            LogOutcome(execution, reason, outcome, error, duration);
            return outcome;
        }
        finally
        {
            if (scope is not null)
            {
                try { scope.Dispose(); }
                catch (Exception e) { _instrumentation.ReportFailure(e); }
            }
            if (span is not null)
                GuardedActivity.Stop(span, null, _instrumentation);
        }
    }

    /// <summary>
    /// Creates a consumer span for an attempt, using the job's <c>trace_parent</c> as the remote parent (or link when
    /// <see cref="PgBoltServerOptions.UseActivityLinks"/> is enabled). Missing or unrecognized values start a root span.
    /// Without a source listener, traceparent is not parsed and no span is created, though <see cref="Activity.Current"/>
    /// is still cleared.
    /// </summary>
    private Activity? StartSpan(Execution execution)
    {
        try
        {
            // Clear ambient Activity inherited from host StartAsync so jobs without trace_parent do not attach to it.
            if (Activity.Current is not null)
            {
                Activity.Current = null;
            }

            if (!Source.HasListeners())
            {
                return null;
            }

            var job = execution.Job;
            var hasParent = ActivityContext.TryParse(job.TraceParent, job.TraceState, isRemote: true, out var parent);
            Activity? span;
            if (_options.UseActivityLinks)
            {
                span = hasParent
                    ? Source.StartActivity(job.Type, ActivityKind.Consumer, default(ActivityContext), links: [new ActivityLink(parent)])
                    : Source.StartActivity(job.Type, ActivityKind.Consumer, default(ActivityContext));
            }
            else
            {
                span = Source.StartActivity(job.Type, ActivityKind.Consumer, parent);
            }
            if (span is null)
            {
                return null;
            }

            if (!string.IsNullOrEmpty(job.Baggage))
            {
                ApplyBaggage(span, job.Baggage);
            }

            if (!span.IsAllDataRequested)
            {
                return span;
            }

            span.SetTag(Attr.MessagingSystem, PgBoltTelemetry.System);
            span.SetTag(Attr.MessagingOperationType, "process");
            span.SetTag(Attr.MessagingDestinationName, execution.Queue);
            span.SetTag(Attr.MessagingMessageId, job.Id.ToString());
            span.SetTag(Attr.JobType, job.Type);
            span.SetTag(Attr.JobAttempt, BoxInt(job.Attempt));
            span.SetTag(Attr.JobMaxAttempts, BoxInt(job.MaxAttempts));
            span.SetTag(Attr.ServerName, _serverName);
            if (job.BatchId is { } batch)
            {
                span.SetTag(Attr.BatchId, batch.ToString());
            }
            if (WorkflowCodes.ParentJob(job.Continuation, job.ParentId) is { } parentJob)
            {
                span.SetTag(Attr.JobParentJobId, parentJob.ToString());
            }
            if (WorkflowCodes.ParentBatch(job.Continuation, job.ParentId) is { } parentBatch)
            {
                span.SetTag(Attr.JobParentBatchId, parentBatch.ToString());
            }
            if (job.RecurringId is not null)
            {
                span.SetTag(Attr.RecurringId, job.RecurringId);
            }
            return span;
        }
        catch (Exception e)
        {
            // A throwing ActivityStarted listener may have already set Activity.Current.
            if (Activity.Current is not null)
            {
                Activity.Current = null;
            }
            _instrumentation.ReportFailure(e);
            return null;
        }
    }

    private IDisposable? BeginScope(Execution execution)
    {
        try { return _jobLogger.BeginScope(new JobLogScope(execution.Job, execution.Queue)); }
        catch (Exception e)
        {
            _instrumentation.ReportFailure(e);
            return null;
        }
    }

    /// <summary>
    /// Records the outcome. Retry and Fail also set Error status, populate error.type from the cancellation reason or
    /// exception type, and record a redacted exception event when a redactor is configured.
    /// </summary>
    private void TagOutcome(Activity span, CancelReason reason, JobOutcome outcome, Exception? error)
    {
        if (!span.IsAllDataRequested)
        {
            return;
        }

        try
        {
            span.SetTag(Attr.JobOutcome, PgBoltMetrics.OutcomeName(outcome));
            if (outcome is not (JobOutcome.Retry or JobOutcome.Fail) || error is null)
            {
                return;
            }
            span.SetStatus(ActivityStatusCode.Error);
            span.SetTag(Attr.ErrorType, reason switch
            {
                CancelReason.Timeout => "timeout",
                CancelReason.HeartbeatLost => "heartbeat_lost",
                CancelReason.LeaseLost => "lease_lost",
                _ => error.GetType().FullName,
            });
            if (_redactor is null)
            {
                span.AddException(error);
            }
            else
            {
                var jobType = span.OperationName;
                span.AddEvent(new ActivityEvent("exception", tags: new ActivityTagsCollection
                {
                    { "exception.type", error.GetType().FullName },
                    { "exception.message", OutcomeClassifier.RedactSafe(_redactor, jobType, error.Message) },
                    { "exception.stacktrace", OutcomeClassifier.RedactSafe(_redactor, jobType, error.ToString()) },
                }));
            }
        }
        catch (Exception e) { _instrumentation.ReportFailure(e); }
    }

    private static void ApplyBaggage(Activity span, string baggage)
    {
        var text = baggage.AsSpan();
        foreach (var range in text.Split(','))
        {
            var part = text[range].Trim();
            if (part.IsEmpty)
            {
                continue;
            }
            var eq = part.IndexOf('=');
            if (eq <= 0)
            {
                continue;
            }
            var keySpan = part[..eq].Trim();
            if (keySpan.IsEmpty)
            {
                continue;
            }
            var valuePart = part[(eq + 1)..];
            var semi = valuePart.IndexOf(';');
            var rawValueSpan = (semi >= 0 ? valuePart[..semi] : valuePart).Trim();
            var key = UnescapeBaggageComponent(keySpan);
            var value = UnescapeBaggageComponent(rawValueSpan);
            span.AddBaggage(key, value);
        }
    }

    private static string UnescapeBaggageComponent(ReadOnlySpan<char> rawSpan)
    {
        var raw = rawSpan.ToString();
        if (rawSpan.IndexOf('%') < 0)
        {
            return raw;
        }
        try
        {
            return Uri.UnescapeDataString(raw);
        }
        catch (UriFormatException)
        {
            return raw;
        }
    }

    /// <summary>Emits the lifecycle event for the classified outcome, with the cancellation reason in Reason.</summary>
    private void LogOutcome(Execution execution, CancelReason reason, JobOutcome outcome, Exception? error, TimeSpan duration)
    {
        var job = execution.Job;
        try
        {
            var loggedError = _redactor is not null && error is not null
                ? new RedactedException(
                    OutcomeClassifier.RedactSafe(_redactor, job.Type, error.Message),
                    OutcomeClassifier.RedactSafe(_redactor, job.Type, error.ToString()))
                : error;
            switch (outcome)
            {
                case JobOutcome.Ack:
                    Log.JobSucceeded(_jobLogger, job.Id, (long)duration.TotalMilliseconds);
                    if (_options.SlowJobWarningThreshold is { } slow && duration >= slow)
                    {
                        Log.JobSlow(_jobLogger, job.Id, job.Type, execution.Queue, (long)duration.TotalMilliseconds,
                            (long)slow.TotalMilliseconds);
                    }
                    break;
                case JobOutcome.Retry { Kind: JobEventKind.NoExecutor } retry:
                    Log.JobNoExecutorWillRetry(_jobLogger, loggedError, job.Id, job.Type, retry.Delay);
                    break;
                case JobOutcome.Retry retry:
                    Log.JobFailedWillRetry(_jobLogger, loggedError, job.Id, job.Attempt, job.MaxAttempts, reason, retry.Delay);
                    break;
                case JobOutcome.Fail { Kind: JobEventKind.NoExecutor }:
                    Log.JobNoExecutorFailed(_jobLogger, loggedError, job.Id, job.Type);
                    break;
                case JobOutcome.Fail:
                    Log.JobFailed(_jobLogger, loggedError, job.Id, job.Attempt, job.MaxAttempts, reason);
                    break;
                case JobOutcome.ConfirmCancel:
                    Log.JobCancelled(_jobLogger, loggedError, job.Id);
                    break;
                case JobOutcome.Release release:
                    Log.JobReleased(_jobLogger, job.Id, release.Ran);
                    break;
            }
        }
        catch (Exception e) { _instrumentation.ReportFailure(e); }
    }

    private sealed class RedactedException(string message, string details) : Exception(message)
    {
        public override string ToString() => details;
    }

    /// <summary>
    /// Uses a positive job TimeoutSeconds, otherwise DefaultJobTimeout (already ≤ MaxJobTimeout). Values above the .NET
    /// timer limit are capped to avoid ArgumentOutOfRangeException. The cap is logged once per job type. For [Job],
    /// BOLT008 already reports it at compile time.
    /// </summary>
    private TimeSpan? TimeoutOf(JobDescriptor descriptor)
    {
        if (descriptor.TimeoutSeconds <= 0)
            return _options.DefaultJobTimeout;
        var own = TimeSpan.FromSeconds(descriptor.TimeoutSeconds);
        if (own <= PgBoltServerOptions.MaxJobTimeout)
            return own;
        if (_cappedTimeoutLogged.TryAdd(descriptor.Name, 0))
            Log.JobTimeoutCapped(_logger, descriptor.Name, descriptor.TimeoutSeconds, PgBoltServerOptions.MaxJobTimeout);
        return PgBoltServerOptions.MaxJobTimeout;
    }

    /// <summary>Treats synchronous executor exceptions and null Task results as ordinary failures.</summary>
    private static ValueTask InvokeExecutor(
        JobExecutorRegistration registration,
        IServiceProvider services,
        ReadOnlyMemory<byte> argsUtf8,
        JobContext jobContext,
        CancellationToken cancellationToken)
    {
        Task? task;
        try
        {
            task = registration.Invoke(services, argsUtf8, jobContext, cancellationToken);
        }
        catch (Exception e)
        {
            return ValueTask.FromException(e);
        }
        return task is null
            ? ValueTask.FromException(new InvalidOperationException(
                $"Executor {registration.JobType.FullName} of job '{registration.Descriptor.Name}' returned a null Task."))
            : new ValueTask(task);
    }

    private static object[] CreateSmallInts()
    {
        var values = new object[SmallIntCacheSize];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = i;
        }
        return values;
    }

    private static object BoxInt(int value) =>
        (uint)value < (uint)SmallInts.Length ? SmallInts[value] : value;

    private static partial class Log
    {
        [LoggerMessage(EventId = 3001, EventName = nameof(JobStarted), Level = LogLevel.Debug,
            Message = "PgBolt: job {JobId} ({JobType}) attempt {Attempt} started on queue {Queue}.")]
        internal static partial void JobStarted(ILogger logger, Guid jobId, string jobType, int attempt, string queue);

        [LoggerMessage(EventId = 3002, EventName = nameof(JobSucceeded), Level = LogLevel.Debug,
            Message = "PgBolt: job {JobId} succeeded in {DurationMs} ms.")]
        internal static partial void JobSucceeded(ILogger logger, Guid jobId, long durationMs);

        [LoggerMessage(EventId = 3003, EventName = nameof(JobFailedWillRetry), Level = LogLevel.Warning,
            Message = "PgBolt: job {JobId} attempt {Attempt} of {MaxAttempts} failed ({Reason}); retrying in {NextAttemptIn}.")]
        internal static partial void JobFailedWillRetry(ILogger logger, Exception? e, Guid jobId, int attempt, int maxAttempts,
            CancelReason reason, TimeSpan nextAttemptIn);

        [LoggerMessage(EventId = 3004, EventName = nameof(JobFailed), Level = LogLevel.Error,
            Message = "PgBolt: job {JobId} failed at attempt {Attempt} of {MaxAttempts} ({Reason}); no attempts left.")]
        internal static partial void JobFailed(ILogger logger, Exception? e, Guid jobId, int attempt, int maxAttempts, CancelReason reason);

        [LoggerMessage(EventId = 3005, EventName = nameof(JobNoExecutorWillRetry), Level = LogLevel.Warning,
            Message = "PgBolt: no executor is registered for job {JobId} of type {JobType}; retrying in {NextAttemptIn}.")]
        internal static partial void JobNoExecutorWillRetry(ILogger logger, Exception? e, Guid jobId, string jobType, TimeSpan nextAttemptIn);

        [LoggerMessage(EventId = 3006, EventName = nameof(JobNoExecutorFailed), Level = LogLevel.Error,
            Message = "PgBolt: no executor is registered for job {JobId} of type {JobType}; the job is failed.")]
        internal static partial void JobNoExecutorFailed(ILogger logger, Exception? e, Guid jobId, string jobType);

        [LoggerMessage(EventId = 3007, EventName = nameof(JobCancelled), Level = LogLevel.Information,
            Message = "PgBolt: job {JobId} was cancelled.")]
        internal static partial void JobCancelled(ILogger logger, Exception? e, Guid jobId);

        [LoggerMessage(EventId = 3008, EventName = nameof(JobReleased), Level = LogLevel.Debug,
            Message = "PgBolt: job {JobId} was released without spending an attempt (ran: {Ran}).")]
        internal static partial void JobReleased(ILogger logger, Guid jobId, bool ran);

        [LoggerMessage(EventId = 3009, EventName = nameof(JobSlow), Level = LogLevel.Warning,
            Message = "PgBolt: job {JobId} ({JobType}) on queue {Queue} took {DurationMs} ms (slow threshold {ThresholdMs} ms).")]
        internal static partial void JobSlow(ILogger logger, Guid jobId, string jobType, string queue, long durationMs, long thresholdMs);

        [LoggerMessage(EventId = 3101, EventName = nameof(JobTimeoutCapped), Level = LogLevel.Warning,
            Message = "PgBolt: job '{JobName}' has TimeoutSeconds = {TimeoutSeconds}, above the .NET timer limit; its timeout is capped at {MaxJobTimeout}.")]
        internal static partial void JobTimeoutCapped(ILogger logger, string jobName, int timeoutSeconds, TimeSpan maxJobTimeout);
    }
}
