using System.Text.Json;

namespace PgBolt;

/// <summary>Client API for enqueuing, querying, controlling, and batching PgBolt jobs.</summary>
public interface IJobClient
{
    /// <summary>Enqueues a strongly typed job.</summary>
    /// <typeparam name="TArgs">Job argument type decorated with <see cref="JobAttribute"/>.</typeparam>
    /// <param name="args">Job arguments payload.</param>
    /// <param name="options">Optional enqueue configuration.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The enqueue outcome containing the job ID when available.</returns>
    ValueTask<EnqueueResult> EnqueueAsync<TArgs>(TArgs args, EnqueueOptions? options = null, CancellationToken ct = default);

    /// <summary>Enqueues multiple strongly typed jobs in a single operation.</summary>
    /// <typeparam name="TArgs">Job argument type decorated with <see cref="JobAttribute"/>.</typeparam>
    /// <param name="args">Job argument payloads to enqueue.</param>
    /// <param name="options">Optional shared enqueue configuration.</param>
    /// <param name="uniqueKeySelector">Optional selector assigning a unique key per item.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>One <see cref="EnqueueResult"/> per input item, in order.</returns>
    ValueTask<IReadOnlyList<EnqueueResult>> EnqueueManyAsync<TArgs>(
        IReadOnlyList<TArgs> args, EnqueueOptions? options = null,
        Func<TArgs, string?>? uniqueKeySelector = null, CancellationToken ct = default);

    /// <summary>Enqueues a job dynamically by registered job name and raw JSON arguments.</summary>
    /// <param name="jobName">Registered job type name.</param>
    /// <param name="args">Serialized JSON arguments element.</param>
    /// <param name="options">Optional enqueue configuration.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The enqueue outcome containing the job ID when available.</returns>
    ValueTask<EnqueueResult> EnqueueAsync(string jobName, JsonElement args, EnqueueOptions? options = null, CancellationToken ct = default);

    /// <summary>Cancels a pending job or requests cancellation for a running job.</summary>
    /// <param name="id">Identifier of the job to cancel.</param>
    /// <param name="reason">Optional cancellation reason recorded in job metadata.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The outcome of the cancellation request.</returns>
    ValueTask<CancelResult> CancelAsync(JobId id, string? reason = null, CancellationToken ct = default);

    /// <summary>Makes a scheduled job eligible for immediate execution.</summary>
    /// <param name="id">Identifier of the scheduled job.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the job was moved to immediate execution; otherwise false.</returns>
    ValueTask<bool> TriggerAsync(JobId id, CancellationToken ct = default);

    /// <summary>
    /// Moves a Failed or Cancelled job to Pending (core §5.9). For a batch member, the batch and any terminal enclosing batches return to Active
    /// synchronously. Their outcomes are recomputed on completion. Continuations already started or cancelled keep their state (Part 5 §6.6).
    /// Requeuing a cancelled member during batch cancellation preserves the cancellation flag. The member may run or be cancelled again, depending
    /// on how far cancellation has progressed. Waiting members of its branch are cancelled. For deterministic behavior, requeue after the batch
    /// reaches a terminal state. Requeuing a cancelled continuation moves it directly to Pending.
    /// </summary>
    /// <param name="id">Identifier of the terminal job to requeue.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The outcome of the requeue attempt.</returns>
    ValueTask<RequeueResult> RequeueAsync(JobId id, CancellationToken ct = default);

    /// <summary>Retrieves job details and lifecycle events for the specified job.</summary>
    /// <param name="id">Identifier of the job to fetch.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The job view, or null if not found.</returns>
    ValueTask<JobInfo?> GetAsync(JobId id, CancellationToken ct = default);

    /// <summary>Creates a graph of continuations and batches (Part 5 §5). SubmitAsync writes the graph in one transaction.</summary>
    /// <param name="options">Optional workflow configuration.</param>
    /// <returns>A single-use workflow builder.</returns>
    IWorkflow Workflow(WorkflowOptions? options = null);

    /// <summary>
    /// Cancels a batch (Part 5 §6.5). Unclaimed members are cancelled immediately. Running jobs receive cancellation through their heartbeat.
    /// Cancellation propagates recursively to nested batches. A member that finishes successfully counts as Succeeded. Waiting members of a
    /// cancelled branch never start. Repeated calls return CancellationRequested without sending another signal. Requires a resolver on a server
    /// with RunMaintenance = true.
    /// </summary>
    /// <param name="id">Identifier of the batch to cancel.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The outcome of the batch cancellation request.</returns>
    ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, CancellationToken ct = default);

    /// <summary>Returns the batch record. Its nonnegative counters can temporarily undercount after a member is requeued (§6.6).</summary>
    /// <param name="id">Identifier of the batch to fetch.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The batch record, or null if not found.</returns>
    ValueTask<BatchInfo?> GetBatchAsync(BatchId id, CancellationToken ct = default);

    /// <summary>Cancels a batch with an optional reason.</summary>
    /// <param name="id">Identifier of the batch to cancel.</param>
    /// <param name="reason">Optional reason recorded for the cancellation.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The outcome of the batch cancellation request.</returns>
    ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, string? reason, CancellationToken ct = default) =>
        CancelBatchAsync(id, ct);

    /// <summary>Returns a page of failed jobs matching the filter.</summary>
    /// <param name="filter">Optional filter criteria and pagination cursor.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Matching failed jobs.</returns>
    ValueTask<IReadOnlyList<JobInfo>> ListFailedAsync(FailedJobFilter? filter = null, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Bulk-requeues failed jobs matching the filter.</summary>
    /// <param name="filter">Filter criteria selecting failed jobs to requeue.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Counts of requeued and skipped jobs.</returns>
    ValueTask<BulkRequeueResult> RequeueManyAsync(FailedJobFilter filter, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Returns a page of jobs belonging to the specified batch.</summary>
    /// <param name="id">Identifier of the batch.</param>
    /// <param name="limit">Maximum number of jobs to return.</param>
    /// <param name="after">Exclusive keyset cursor from the previous page.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Jobs belonging to the batch.</returns>
    ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(BatchId id, int limit = 100, JobId? after = null, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Returns a page of jobs belonging to the specified batch, optionally filtered by state.</summary>
    /// <param name="id">Identifier of the batch.</param>
    /// <param name="state">Optional job state filter; null returns all states.</param>
    /// <param name="limit">Maximum number of jobs to return.</param>
    /// <param name="after">Exclusive keyset cursor from the previous page.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Jobs belonging to the batch matching the requested state.</returns>
    ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(BatchId id, JobState? state, int limit = 100, JobId? after = null, CancellationToken ct = default) =>
        state is null
            ? ListBatchJobsAsync(id, limit, after, ct)
            : throw new NotSupportedException();

    /// <summary>Adds a new job to an existing batch.</summary>
    /// <typeparam name="TArgs">Job argument type decorated with <see cref="JobAttribute"/>.</typeparam>
    /// <param name="batchId">Identifier of the target batch.</param>
    /// <param name="args">Job arguments payload.</param>
    /// <param name="options">Optional enqueue configuration.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The enqueue outcome for the new batch member.</returns>
    ValueTask<EnqueueResult> AddToBatchAsync<TArgs>(BatchId batchId, TArgs args, EnqueueOptions? options = null, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Adds multiple strongly typed jobs to an existing batch in a single operation.</summary>
    /// <typeparam name="TArgs">Job argument type decorated with <see cref="JobAttribute"/>.</typeparam>
    /// <param name="batchId">Identifier of the target batch.</param>
    /// <param name="args">Job argument payloads to append to the batch.</param>
    /// <param name="options">Optional shared enqueue configuration.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Identifiers of the newly created batch member jobs, in order.</returns>
    ValueTask<IReadOnlyList<JobId>> AddManyToBatchAsync<TArgs>(BatchId batchId, IReadOnlyList<TArgs> args, EnqueueOptions? options = null, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Deletes a job record if eligible for deletion.</summary>
    /// <param name="id">Identifier of the job to delete.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the job was deleted; otherwise false.</returns>
    ValueTask<bool> DeleteAsync(JobId id, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Permanently deletes failed jobs matching the filter up to the specified limit.</summary>
    /// <param name="filter">Optional filter criteria selecting failed jobs to purge.</param>
    /// <param name="limit">Maximum number of failed jobs to delete.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Number of failed jobs purged.</returns>
    ValueTask<int> PurgeFailedAsync(FailedJobFilter? filter = null, int limit = 1000, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Moves a pending or scheduled job to a new execution timestamp.</summary>
    /// <param name="id">Identifier of the job to reschedule.</param>
    /// <param name="runAt">New UTC execution timestamp.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the job was rescheduled; otherwise false.</returns>
    ValueTask<bool> RescheduleAsync(JobId id, DateTimeOffset runAt, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Reschedules a pending or scheduled job relative to the database server's current time.</summary>
    /// <param name="id">Identifier of the job to reschedule.</param>
    /// <param name="delay">Delay measured from the database server's now().</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the job was rescheduled; otherwise false.</returns>
    ValueTask<bool> RescheduleAsync(JobId id, TimeSpan delay, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Creates an open batch in <see cref="BatchState.Building"/> so members can be added across multiple calls before sealing.</summary>
    /// <param name="options">Optional timeout and parent batch settings.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Identifier of the newly created open batch.</returns>
    ValueTask<BatchId> CreateOpenBatchAsync(BatchOptions? options = null, CancellationToken ct = default) =>
        throw new NotSupportedException();

    /// <summary>Seals an open batch so it transitions from <see cref="BatchState.Building"/> to active evaluation.</summary>
    /// <param name="batchId">Identifier of the open batch to seal.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>True if the batch was sealed; otherwise false.</returns>
    ValueTask<bool> SealBatchAsync(BatchId batchId, CancellationToken ct = default) =>
        throw new NotSupportedException();
}
