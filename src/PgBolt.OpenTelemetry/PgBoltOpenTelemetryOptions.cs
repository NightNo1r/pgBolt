namespace PgBolt;

/// <summary>Options for registering PgBolt metrics with OpenTelemetry.</summary>
public sealed class PgBoltOpenTelemetryOptions
{
    /// <summary>Maximum number of metric points (unique tag combinations) per PgBolt metric stream. Null uses the SDK default.</summary>
    public int? CardinalityLimit { get; set; }
}
