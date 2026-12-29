using System.Text.Json;

namespace PgBolt;

/// <summary>
/// Client view of a job. An Awaiting queue row is waiting for its parent and has RunAt = null. ParentId identifies a parent job (continuation
/// codes 1, 2, 6, and 7), and ParentBatchId identifies a parent batch (3, 4, 8, and 9). For a member of a batch continuation (5), both are null
/// and BatchId identifies the containing batch. Continuation is OnSuccess for 1 and 3, OnAnyFinished for 2 and 4, OnFailed for 6 and 8,
/// OnCancelled for 7 and 9, and null for 5 or NULL (Part 5 §5.3).
/// </summary>
/// <param name="Id">Job identifier.</param>
/// <param name="Name">Registered job type name.</param>
/// <param name="Queue">Queue containing the job.</param>
/// <param name="Priority">Job priority.</param>
/// <param name="State">Current job state.</param>
/// <param name="Attempt">Current or last attempt number.</param>
/// <param name="MaxAttempts">Maximum number of attempts allowed.</param>
/// <param name="CreatedAt">Timestamp when the job was created.</param>
/// <param name="RunAt">Scheduled execution time, or null when awaiting a parent or terminal.</param>
/// <param name="StartedAt">Timestamp when execution started, or null if not yet started.</param>
/// <param name="FinishedAt">Timestamp when the job reached a terminal state, or null if unfinished.</param>
/// <param name="ServerId">Server currently holding or last holding the lease, if any.</param>
/// <param name="UniqueKey">Deduplication key assigned to the job, if any.</param>
/// <param name="CancellationRequested">Whether cancellation has been requested for the job.</param>
/// <param name="Args">Serialized JSON arguments payload.</param>
/// <param name="Events">Recorded lifecycle events for the job.</param>
/// <param name="RecurringJobId">Recurring schedule identifier, if created by a schedule.</param>
/// <param name="ScheduledAt">Cron occurrence timestamp, if created by a schedule.</param>
/// <param name="ParentId">Parent job identifier for job continuations.</param>
/// <param name="ParentBatchId">Parent batch identifier for batch continuations.</param>
/// <param name="BatchId">Containing batch identifier for batch members.</param>
/// <param name="Continuation">Continuation condition relative to the parent, if any.</param>
/// <param name="Headers">Custom metadata headers attached to the job, if any.</param>
/// <param name="CancelReason">Optional cancellation reason recorded when cancelled.</param>
/// <param name="Progress">Last reported completion percentage from 0 through 100, if any.</param>
/// <param name="ProgressMessage">Optional message associated with the last progress report.</param>
public sealed record JobInfo(
    JobId Id,
    string Name,
    string Queue,
    short Priority,
    JobState State,
    int Attempt,
    int MaxAttempts,
    DateTimeOffset CreatedAt,
    DateTimeOffset? RunAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt,
    Guid? ServerId,
    string? UniqueKey,
    bool CancellationRequested,
    JsonElement Args,
    IReadOnlyList<JobEventInfo> Events,
    string? RecurringJobId = null,
    DateTimeOffset? ScheduledAt = null,
    JobId? ParentId = null,
    BatchId? ParentBatchId = null,
    BatchId? BatchId = null,
    ContinuationCondition? Continuation = null,
    IReadOnlyDictionary<string, string>? Headers = null,
    string? CancelReason = null,
    int? Progress = null,
    string? ProgressMessage = null);

/// <summary>Lifecycle event recorded for a job.</summary>
/// <param name="Kind">Kind of event.</param>
/// <param name="At">UTC timestamp when the event was recorded.</param>
/// <param name="ServerId">Server that emitted the event, if applicable.</param>
/// <param name="Attempt">Attempt number associated with the event, if applicable.</param>
/// <param name="Message">Optional diagnostic message.</param>
/// <param name="Exception">Optional formatted exception details.</param>
public sealed record JobEventInfo(JobEventKind Kind, DateTimeOffset At, Guid? ServerId, int? Attempt, string? Message, string? Exception);
