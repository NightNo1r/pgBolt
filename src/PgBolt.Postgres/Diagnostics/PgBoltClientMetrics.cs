using System.Diagnostics;
using System.Diagnostics.Metrics;
using static PgBolt.Postgres.Diagnostics.PgBoltTelemetry;

namespace PgBolt.Postgres.Diagnostics;

/// <summary>Values for the <c>pgbolt.enqueue.result</c> tag.</summary>
internal static class EnqueueResults
{
    public const string Created = "created";
    public const string Duplicate = "duplicate";
}

/// <summary>Client API metrics. Measurement callback failures are isolated from client calls.</summary>
internal sealed class PgBoltClientMetrics(PgBoltInstrumentation instrumentation)
{
    private readonly Counter<long> _enqueued =
        instrumentation.Meter.CreateCounter<long>(PgBoltDiagnostics.Instruments.JobEnqueued, "{job}");

    private readonly Counter<long> _storageRetries =
        instrumentation.Meter.CreateCounter<long>(PgBoltDiagnostics.Instruments.StorageRetries, "{retry}");

    private readonly Counter<long> _clientErrors =
        instrumentation.Meter.CreateCounter<long>(PgBoltDiagnostics.Instruments.ClientErrors, "{error}");

    private readonly Histogram<double> _enqueueDuration =
        instrumentation.Meter.CreateHistogram<double>(
            PgBoltDiagnostics.Instruments.ClientEnqueueDuration,
            "s",
            description: null,
            advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = PgBoltDiagnostics.HistogramBuckets.Job });

    /// <summary>Number of rows enqueued for one (queue, type, result) combination. Skips a <paramref name="count"/> of zero.</summary>
    public void Enqueued(string queue, string jobType, string result, int count)
    {
        if (count <= 0 || !_enqueued.Enabled)
        {
            return;
        }

        GuardedInstruments.Add(_enqueued, count,
            new TagList { { Attr.Queue, queue }, { Attr.JobType, jobType }, { Attr.EnqueueResult, result } }, instrumentation);
    }

    public void StorageRetry(string reason)
    {
        if (!_storageRetries.Enabled)
        {
            return;
        }

        GuardedInstruments.Add(_storageRetries, 1,
            new TagList { { Attr.ErrorType, reason } }, instrumentation);
    }

    public void ClientError(string operation, Exception error)
    {
        if (!_clientErrors.Enabled)
        {
            return;
        }

        GuardedInstruments.Add(_clientErrors, 1,
            new TagList
            {
                { Attr.StorageOperation, operation },
                { Attr.ErrorType, error.GetType().Name },
            }, instrumentation);
    }

    public void EnqueueDuration(string queue, string jobType, double seconds)
    {
        if (!_enqueueDuration.Enabled)
        {
            return;
        }

        GuardedInstruments.Record(_enqueueDuration, seconds,
            new TagList
            {
                { Attr.Queue, queue },
                { Attr.JobType, jobType },
            }, instrumentation);
    }
}
