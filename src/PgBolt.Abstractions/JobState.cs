namespace PgBolt;

/// <summary>Job state visible to clients. Scheduled, Enqueued, and Processing are derived from the queue row (§2).</summary>
public enum JobState
{
    /// <summary>Job is waiting for a future <c>run_at</c> timestamp.</summary>
    Scheduled,

    /// <summary>Job is ready to be claimed by a worker.</summary>
    Enqueued,

    /// <summary>Job is currently leased and executing on a worker.</summary>
    Processing,

    /// <summary>Job is waiting for its parent job or batch continuation condition.</summary>
    Awaiting,

    /// <summary>Job completed successfully.</summary>
    Succeeded,

    /// <summary>Job ended in terminal failure.</summary>
    Failed,

    /// <summary>Job was cancelled.</summary>
    Cancelled,
}
