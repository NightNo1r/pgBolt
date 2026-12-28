using System.Diagnostics;
using System.Diagnostics.Metrics;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace PgBolt.OpenTelemetry.Tests;

public class InstrumentationTests
{
    [Fact]
    public void Tracer_extension_subscribes_PgBolt_source()
    {
        var exported = new List<Activity>();
        using var provider = Sdk.CreateTracerProviderBuilder()
            .AddPgBoltInstrumentation()
            .AddInMemoryExporter(exported)
            .Build();
        using var source = new ActivitySource(PgBoltDiagnostics.ActivitySourceName);

        source.StartActivity("x")!.Dispose();

        Assert.Contains(exported, a => a.OperationName == "x");
    }

    [Fact]
    public void Meter_extension_applies_histogram_buckets()
    {
        var exported = new List<Metric>();
        using var provider = Sdk.CreateMeterProviderBuilder()
            .AddPgBoltInstrumentation()
            .AddInMemoryExporter(exported)
            .Build();
        using var meter = new Meter(PgBoltDiagnostics.MeterName);
        var expected = new Dictionary<string, IReadOnlyList<double>>
        {
            [PgBoltDiagnostics.Instruments.JobDuration] = PgBoltDiagnostics.HistogramBuckets.Job,
            [PgBoltDiagnostics.Instruments.JobWaitTime] = PgBoltDiagnostics.HistogramBuckets.Job,
            [PgBoltDiagnostics.Instruments.ClientEnqueueDuration] = PgBoltDiagnostics.HistogramBuckets.Job,
            [PgBoltDiagnostics.Instruments.MaintenanceDuration] = PgBoltDiagnostics.HistogramBuckets.Maintenance,
        };
        foreach (var name in expected.Keys)
            meter.CreateHistogram<double>(name).Record(1);

        provider.ForceFlush();

        foreach (var (name, boundaries) in expected)
        {
            var metric = Assert.Single(exported, m => m.Name == name);
            var point = Assert.Single(ToList(metric));
            var actual = new List<double>();
            foreach (var bucket in point.GetHistogramBuckets())
                if (!double.IsPositiveInfinity(bucket.ExplicitBound))
                    actual.Add(bucket.ExplicitBound);
            Assert.Equal(boundaries, actual);
        }
    }

    [Fact]
    public void Extensions_throw_on_null_builder()
    {
        TracerProviderBuilder tracer = null!;
        MeterProviderBuilder meter = null!;

        Assert.Throws<ArgumentNullException>(() => tracer.AddPgBoltInstrumentation());
        Assert.Throws<ArgumentNullException>(() => meter.AddPgBoltInstrumentation());
        Assert.Throws<ArgumentNullException>(() => meter.AddPgBoltInstrumentation(_ => { }));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Meter_extension_rejects_non_positive_cardinality_limit(int invalidLimit)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Sdk.CreateMeterProviderBuilder().AddPgBoltInstrumentation(o => o.CardinalityLimit = invalidLimit));
    }

    [Fact]
    public void Meter_extension_applies_cardinality_limit_without_duplicating_histograms()
    {
        var exported = new List<Metric>();
        using var provider = Sdk.CreateMeterProviderBuilder()
            .AddPgBoltInstrumentation(o => o.CardinalityLimit = 2)
            .AddInMemoryExporter(exported)
            .Build();
        using var meter = new Meter(PgBoltDiagnostics.MeterName);
        var counter = meter.CreateCounter<long>(PgBoltDiagnostics.Instruments.JobEnqueued);
        var histogram = meter.CreateHistogram<double>(PgBoltDiagnostics.Instruments.JobDuration);
        var enqueueHistogram = meter.CreateHistogram<double>(PgBoltDiagnostics.Instruments.ClientEnqueueDuration);

        for (var i = 0; i < 5; i++)
        {
            var tag = new KeyValuePair<string, object?>("queue", $"q{i}");
            counter.Add(1, tag);
            histogram.Record(0.5, tag);
            enqueueHistogram.Record(0.5, tag);
        }

        provider.ForceFlush();

        var counterMetric = Assert.Single(exported, m => m.Name == PgBoltDiagnostics.Instruments.JobEnqueued);
        var counterPoints = ToList(counterMetric);
        Assert.Equal(2, counterPoints.Count(p => !IsOverflow(p)));
        Assert.Contains(counterPoints, IsOverflow);

        foreach (var histogramName in new[]
        {
            PgBoltDiagnostics.Instruments.JobDuration,
            PgBoltDiagnostics.Instruments.ClientEnqueueDuration,
        })
        {
            var histogramMetric = Assert.Single(exported, m => m.Name == histogramName);
            var histogramPoints = ToList(histogramMetric);
            Assert.Equal(2, histogramPoints.Count(p => !IsOverflow(p)));
            Assert.Contains(histogramPoints, IsOverflow);
            var actualBounds = new List<double>();
            foreach (var bucket in histogramPoints[0].GetHistogramBuckets())
            {
                if (!double.IsPositiveInfinity(bucket.ExplicitBound))
                {
                    actualBounds.Add(bucket.ExplicitBound);
                }
            }
            Assert.Equal(PgBoltDiagnostics.HistogramBuckets.Job, actualBounds);
        }
    }

    private static bool IsOverflow(MetricPoint point)
    {
        foreach (var tag in point.Tags)
        {
            if (tag.Key == "otel.metric.overflow" && tag.Value is true)
            {
                return true;
            }
        }

        return false;
    }

    private static List<MetricPoint> ToList(Metric metric)
    {
        var points = new List<MetricPoint>();
        foreach (var point in metric.GetMetricPoints())
            points.Add(point);
        return points;
    }
}
