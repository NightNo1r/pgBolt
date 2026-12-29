namespace PgBolt;

/// <summary>Codes stored in job_events.kind (§4.3). New codes are appended.</summary>
public enum JobEventKind : short
{
    /// <summary>Job attempt failed and was scheduled for retry.</summary>
    Retry = 1,

    /// <summary>Job reached the terminal Failed state.</summary>
    Failed = 2,

    /// <summary>Worker lease expired before the job reported completion.</summary>
    LeaseExpired = 3,

    /// <summary>Job was cancelled.</summary>
    Cancelled = 4,

    /// <summary>Terminal job was manually requeued back to pending.</summary>
    Requeued = 5,

    /// <summary>Scheduled job was manually triggered to run immediately.</summary>
    Triggered = 6,

    /// <summary>No registered executor matched the job type on the claiming worker.</summary>
    NoExecutor = 7,
}
