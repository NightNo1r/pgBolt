using System.Diagnostics;
using static PgBolt.Postgres.Diagnostics.PgBoltTelemetry;

namespace PgBolt.Postgres.Diagnostics;

/// <summary>
/// Producer span for one client API call. <see cref="ActivitySource"/> listeners run synchronously and can throw. Guards each
/// <see cref="Activity"/> access, reports failures through <see cref="PgBoltInstrumentation.ReportFailure"/>, and restores the previous
/// <see cref="Activity.Current"/> without changing the outcome of the call.
/// </summary>
internal readonly struct ProducerSpan : IDisposable
{
    private readonly PgBoltInstrumentation _instrumentation;
    private readonly Activity? _activity;
    private readonly Activity? _saved;

    private ProducerSpan(PgBoltInstrumentation instrumentation, Activity? activity, Activity? saved,
        string? traceParent, string? traceState, string? baggage)
    {
        _instrumentation = instrumentation;
        _activity = activity;
        _saved = saved;
        TraceParent = traceParent;
        TraceState = traceState;
        Baggage = baggage;
    }

    /// <summary>
    /// Value for <c>trace_parent</c>. Uses this span's W3C ID if available, then the restored current <see cref="Activity"/>'s W3C ID, otherwise
    /// <c>null</c>.
    /// </summary>
    public string? TraceParent { get; }

    public string? TraceState { get; }

    public string? Baggage { get; }

    public static ProducerSpan StartEnqueue(PgBoltInstrumentation instrumentation, string jobType, int messageCount)
    {
        if (!Source.HasListeners())
        {
            var current = Activity.Current;
            return new ProducerSpan(instrumentation, null, null, CurrentTraceParent(),
                current is { IdFormat: ActivityIdFormat.W3C } ? NormalizeTraceState(current.TraceStateString) : null,
                SerializeBaggage(current));
        }

        return Start(instrumentation, "enqueue", null, jobType, messageCount, null);
    }

    public static ProducerSpan Start(PgBoltInstrumentation instrumentation, string operation, string? queue,
        string? jobType, int messageCount, string? recurringId)
    {
        var saved = Activity.Current;
        // Skip creating the span and formatting its name when there are no listeners.
        if (!Source.HasListeners())
        {
            return new ProducerSpan(instrumentation, null, saved, CurrentTraceParent(),
                saved is { IdFormat: ActivityIdFormat.W3C } ? NormalizeTraceState(saved.TraceStateString) : null,
                SerializeBaggage(saved));
        }

        Activity? activity = null;
        try
        {
            var name = jobType is null ? operation : $"{operation} {jobType}";
            activity = Source.StartActivity(name, ActivityKind.Producer);
            if (activity is not null)
            {
                activity.SetTag(Attr.MessagingSystem, PgBoltTelemetry.System);
                activity.SetTag(Attr.MessagingOperationType, "send");
                if (queue is not null)
                    activity.SetTag(Attr.MessagingDestinationName, queue);
                if (jobType is not null)
                    activity.SetTag(Attr.JobType, jobType);
                if (messageCount > 1)
                    activity.SetTag(Attr.MessagingBatchMessageCount, messageCount);
                if (recurringId is not null)
                    activity.SetTag(Attr.RecurringId, recurringId);
            }
        }
        catch (Exception e)
        {
            // A throwing ActivityStarted listener may have left the unstarted span as Activity.Current.
            // Restore Current before reporting the failure so logs see the outer span.
            Activity.Current = saved;
            instrumentation.ReportFailure(e);
            activity = null;
        }

        var w3cSource = activity is { IdFormat: ActivityIdFormat.W3C } ? activity
            : Activity.Current is { IdFormat: ActivityIdFormat.W3C } c ? c : null;
        var traceParent = w3cSource?.Id;
        var traceState = w3cSource is null ? null : NormalizeTraceState(w3cSource.TraceStateString);
        var baggage = SerializeBaggage(activity ?? Activity.Current);
        return new ProducerSpan(instrumentation, activity, saved, traceParent, traceState, baggage);
    }

    private static string? NormalizeTraceState(string? traceState) =>
        string.IsNullOrEmpty(traceState) ? null : traceState;

    private static string? SerializeBaggage(Activity? activity)
    {
        if (activity is null)
        {
            return null;
        }

        System.Text.StringBuilder? sb = null;
        foreach (var pair in activity.Baggage)
        {
            if (pair.Value is null)
            {
                continue;
            }

            if (sb is null)
            {
                sb = new System.Text.StringBuilder(64);
            }
            else
            {
                sb.Append(',');
            }

            sb.Append(Uri.EscapeDataString(pair.Key));
            sb.Append('=');
            sb.Append(Uri.EscapeDataString(pair.Value));
        }

        return sb?.ToString();
    }

    /// <summary>The queue is known after the span starts. A <c>null</c> queue leaves the tag unset.</summary>
    public void SetQueue(string? queue)
    {
        if (queue is null || _activity is null)
            return;
        try { _activity.SetTag(Attr.MessagingDestinationName, queue); }
        catch (Exception e) { _instrumentation.ReportFailure(e); }
    }

    public void Fail(Exception error, string? jobType = null, IJobArgsRedactor? redactor = null)
    {
        if (_activity is null)
        {
            return;
        }

        try
        {
            _activity.SetStatus(ActivityStatusCode.Error);
            _activity.SetTag(Attr.ErrorType, error.GetType().FullName);
            if (redactor is not null && jobType is not null)
            {
                var redacted = redactor.RedactException(jobType, error.Message);
                _activity.SetStatus(ActivityStatusCode.Error, redacted);
                _activity.SetTag("exception.type", error.GetType().FullName);
                _activity.SetTag("exception.message", redacted);
            }
            else
            {
                _activity.AddException(error);
            }
        }
        catch (Exception e) { _instrumentation.ReportFailure(e); }
    }

    public void Dispose()
    {
        if (_activity is not null)
            GuardedActivity.Stop(_activity, _saved, _instrumentation);
    }
}
