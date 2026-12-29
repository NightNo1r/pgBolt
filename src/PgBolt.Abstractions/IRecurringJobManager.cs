using System.Text.Json;

namespace PgBolt;

/// <summary>
/// Manages recurring schedules at runtime (Part 4 §4.2). For code-defined schedules (Owner != null), the API supports reading, pausing,
/// resuming, and triggering. AddOrUpdate and Remove throw InvalidOperationException for these schedules.
/// </summary>
public interface IRecurringJobManager
{
    /// <summary>Creates or updates a strongly typed recurring schedule.</summary>
    /// <typeparam name="TArgs">Job argument type decorated with <see cref="JobAttribute"/>.</typeparam>
    /// <param name="id">Unique schedule identifier.</param>
    /// <param name="cron">Cron expression defining the schedule.</param>
    /// <param name="args">Job arguments payload.</param>
    /// <param name="options">Optional schedule options.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <remarks>The generator registers TArgs metadata (JobMetadata&lt;TArgs&gt;) at the call site, as it does for EnqueueAsync.</remarks>
    ValueTask AddOrUpdateAsync<TArgs>(string id, string cron, TArgs args, RecurringJobOptions? options = null, CancellationToken ct = default);

    /// <summary>Creates or updates a dynamic recurring schedule using a registered job name and raw JSON arguments.</summary>
    /// <param name="id">Unique schedule identifier.</param>
    /// <param name="jobName">Registered job type name.</param>
    /// <param name="cron">Cron expression defining the schedule.</param>
    /// <param name="args">Serialized JSON arguments element.</param>
    /// <param name="options">Optional schedule options.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    ValueTask AddOrUpdateAsync(string id, string jobName, string cron, JsonElement args, RecurringJobOptions? options = null,
        CancellationToken ct = default);

    /// <summary>Removes the specified recurring schedule.</summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>false if the schedule does not exist.</returns>
    ValueTask<bool> RemoveAsync(string id, CancellationToken ct = default);

    /// <summary>Pauses the specified recurring schedule.</summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the schedule was paused; false if it does not exist.</returns>
    ValueTask<bool> PauseAsync(string id, CancellationToken ct = default);

    /// <summary>Resumes the schedule. Its misfire policy handles occurrences missed during the pause.</summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the schedule was resumed; false if it does not exist.</returns>
    ValueTask<bool> ResumeAsync(string id, CancellationToken ct = default);

    /// <summary>
    /// Enqueues a job immediately without advancing the cursor. Returns null if the schedule does not exist. Throws UnknownJobException if the type
    /// is absent from job_types, or InvalidOperationException if a direct SQL write left NULL elements in retry_delays.
    /// </summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The enqueue outcome, or null if the schedule does not exist.</returns>
    ValueTask<EnqueueResult?> TriggerAsync(string id, CancellationToken ct = default);

    /// <summary>
    /// Returns the full record, or null if the schedule does not exist. A direct SQL write can store values that RecurringJobInfo cannot represent,
    /// such as months in catch_up_window, an interval outside the TimeSpan range, or NULL elements in retry_delays. In that case,
    /// InvalidOperationException identifies the schedule, the field, and how to fix it.
    /// </summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The recurring job record, or null if not found.</returns>
    ValueTask<RecurringJobInfo?> GetAsync(string id, CancellationToken ct = default);

    /// <summary>Lists all recurring schedules.</summary>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>All recurring job records.</returns>
    ValueTask<IReadOnlyList<RecurringJobInfo>> ListAsync(CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Triggers a recurring schedule once with optional argument, queue, and priority overrides.</summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="argsOverride">Optional JSON arguments replacing the schedule's stored arguments.</param>
    /// <param name="queueOverride">Optional queue override.</param>
    /// <param name="priorityOverride">Optional priority override.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The enqueue outcome, or null if the schedule does not exist.</returns>
    ValueTask<EnqueueResult?> TriggerAsync(string id, JsonElement? argsOverride, string? queueOverride = null, short? priorityOverride = null, CancellationToken ct = default) =>
        TriggerAsync(id, ct);

    /// <summary>Pauses a recurring schedule and records the actor.</summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="actor">Optional identifier of the caller pausing the schedule.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the schedule was paused; false if it does not exist.</returns>
    ValueTask<bool> PauseAsync(string id, string? actor, CancellationToken ct = default) =>
        PauseAsync(id, ct);

    /// <summary>Resumes a recurring schedule and records the actor.</summary>
    /// <param name="id">Schedule identifier.</param>
    /// <param name="actor">Optional identifier of the caller resuming the schedule.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the schedule was resumed; false if it does not exist.</returns>
    ValueTask<bool> ResumeAsync(string id, string? actor, CancellationToken ct = default) =>
        ResumeAsync(id, ct);
}
