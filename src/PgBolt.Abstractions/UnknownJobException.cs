namespace PgBolt;

/// <summary>Thrown when a dynamic enqueue or trigger references a job name absent from <c>job_types</c>.</summary>
/// <param name="jobName">Unrecognized job type name.</param>
public sealed class UnknownJobException(string jobName)
    : Exception($"Job '{jobName}' is not published in job_types.")
{
    /// <summary>The unrecognized job type name.</summary>
    public string JobName { get; } = jobName;
}
