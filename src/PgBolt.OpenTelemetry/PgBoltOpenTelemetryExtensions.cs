using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace PgBolt;

/// <summary>Connects PgBolt traces and metrics to the OpenTelemetry SDK.</summary>
public static class PgBoltOpenTelemetryExtensions
{
    /// <summary>Subscribes the tracer provider to the PgBolt activity source.</summary>
    public static TracerProviderBuilder AddPgBoltInstrumentation(this TracerProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddSource(PgBoltDiagnostics.ActivitySourceName);
    }

    /// <summary>
    /// Subscribes the meter provider to the PgBolt <c>Meter</c> and configures histogram views so SDKs that ignore instrument advice use the same
    /// bucket boundaries.
    /// </summary>
    public static MeterProviderBuilder AddPgBoltInstrumentation(this MeterProviderBuilder builder) =>
        builder.AddPgBoltInstrumentation(configure: null);

    /// <summary>
    /// Subscribes the meter provider to the PgBolt <c>Meter</c>, configures histogram bucket boundaries, and applies
    /// <see cref="PgBoltOpenTelemetryOptions"/> (including stream cardinality limits).
    /// </summary>
    public static MeterProviderBuilder AddPgBoltInstrumentation(
        this MeterProviderBuilder builder,
        Action<PgBoltOpenTelemetryOptions>? configure)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var options = new PgBoltOpenTelemetryOptions();
        configure?.Invoke(options);

        if (options.CardinalityLimit is <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(configure),
                options.CardinalityLimit,
                "PgBoltOpenTelemetryOptions.CardinalityLimit must be greater than zero.");
        }

        var limit = options.CardinalityLimit;
        builder
            .AddMeter(PgBoltDiagnostics.MeterName)
            .AddView(PgBoltDiagnostics.Instruments.JobDuration, Buckets(PgBoltDiagnostics.HistogramBuckets.Job, limit))
            .AddView(PgBoltDiagnostics.Instruments.JobWaitTime, Buckets(PgBoltDiagnostics.HistogramBuckets.Job, limit))
            .AddView(PgBoltDiagnostics.Instruments.ClientEnqueueDuration, Buckets(PgBoltDiagnostics.HistogramBuckets.Job, limit))
            .AddView(PgBoltDiagnostics.Instruments.MaintenanceDuration, Buckets(PgBoltDiagnostics.HistogramBuckets.Maintenance, limit));

        if (limit is { } cardinalityLimit)
        {
            // Exclude the four histogram instruments so OpenTelemetry does not emit duplicate streams for them.
            builder.AddView(instrument =>
                instrument.Meter.Name == PgBoltDiagnostics.MeterName
                && instrument.Name is not PgBoltDiagnostics.Instruments.JobDuration
                && instrument.Name is not PgBoltDiagnostics.Instruments.JobWaitTime
                && instrument.Name is not PgBoltDiagnostics.Instruments.ClientEnqueueDuration
                && instrument.Name is not PgBoltDiagnostics.Instruments.MaintenanceDuration
                    ? new MetricStreamConfiguration { CardinalityLimit = cardinalityLimit }
                    : null);
        }

        return builder;
    }

    private static ExplicitBucketHistogramConfiguration Buckets(IReadOnlyList<double> boundaries, int? cardinalityLimit) =>
        new() { Boundaries = [.. boundaries], CardinalityLimit = cardinalityLimit };
}
