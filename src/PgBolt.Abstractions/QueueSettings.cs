namespace PgBolt;

/// <summary>
/// Code-defined settings and overrides for a queue's concurrency limit and weight. A queue without a database record has neither an effective
/// limit nor a weight.
/// </summary>
/// <param name="Queue">Queue name.</param>
/// <param name="DefaultMaxConcurrency">Code-defined maximum concurrency, or null when unlimited.</param>
/// <param name="DefaultWeight">Code-defined scheduling weight, or null when unset.</param>
/// <param name="DefaultPublishedBy">Identifier of the server that published the code-defined defaults.</param>
/// <param name="OverrideConcurrencySet">Whether a concurrency override is active.</param>
/// <param name="OverrideMaxConcurrency">Concurrency override value when <paramref name="OverrideConcurrencySet"/> is true.</param>
/// <param name="OverrideConcurrencyUpdatedBy">Actor that last updated the concurrency override.</param>
/// <param name="OverrideConcurrencyUpdatedAt">UTC timestamp when the concurrency override was last updated.</param>
/// <param name="OverrideWeightSet">Whether a weight override is active.</param>
/// <param name="OverrideWeight">Weight override value when <paramref name="OverrideWeightSet"/> is true.</param>
/// <param name="OverrideWeightUpdatedBy">Actor that last updated the weight override.</param>
/// <param name="OverrideWeightUpdatedAt">UTC timestamp when the weight override was last updated.</param>
/// <param name="ExplicitlyPaused">Whether the queue is explicitly paused independently of its concurrency limit.</param>
/// <param name="ClusterMaxJobsPerSecond">Optional cluster-wide rate limit in jobs per second.</param>
public sealed record QueueSettings(
    string Queue,
    int? DefaultMaxConcurrency,
    int? DefaultWeight,
    string? DefaultPublishedBy,
    bool OverrideConcurrencySet,
    int? OverrideMaxConcurrency,
    string? OverrideConcurrencyUpdatedBy,
    DateTimeOffset? OverrideConcurrencyUpdatedAt,
    bool OverrideWeightSet,
    int? OverrideWeight,
    string? OverrideWeightUpdatedBy,
    DateTimeOffset? OverrideWeightUpdatedAt,
    bool ExplicitlyPaused = false,
    double? ClusterMaxJobsPerSecond = null)
{
    /// <summary>
    /// The concurrency override if set, including an explicit unlimited override. Otherwise uses the code-defined limit. Null means unlimited.
    /// </summary>
    public int? EffectiveMaxConcurrency => OverrideConcurrencySet ? OverrideMaxConcurrency : DefaultMaxConcurrency;

    /// <summary>True when the queue is explicitly paused or when its effective concurrency limit is zero.</summary>
    public bool Paused => ExplicitlyPaused || EffectiveMaxConcurrency == 0;

    /// <summary>
    /// The weight override if set, including an explicit override that removes the weight. Otherwise uses the code-defined weight. Null means no
    /// weight.
    /// </summary>
    public int? EffectiveWeight => OverrideWeightSet ? OverrideWeight : DefaultWeight;
}
