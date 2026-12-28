using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging;
using PgBolt.Postgres.Storage;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Sends acknowledgments in batches on reaching the batch size, on a timer, or when a cluster limit leaves the server
/// idle. Other outcomes are sent individually with bounded concurrency. Each attempt starts with a CAS from
/// OutcomePending to OutcomeInFlight. Errors return the entry to OutcomePending for retry with backoff from 100 ms to
/// 5 s, within a LeaseDuration budget from the first attempt. An entry leaves the table only when sending finishes
/// through success, LeaseLost, budget expiry or shutdown cancellation. On success or LeaseLost, onLeaseFreed receives
/// the execution's queue. The outcome statement has returned and the next dequeue can see the freed cluster slot.
/// </summary>
internal sealed partial class CompletionSink
{
    private static readonly TimeSpan MinBackoff = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan RetryLogPeriod = TimeSpan.FromSeconds(10);

    private readonly Guid _serverId;
    private readonly IServerStore _store;
    private readonly ExecutionTable _table;
    private readonly PgBoltServerOptions _options;
    private readonly MonoClock _clock;
    private readonly ILogger _logger;
    private readonly OutcomeStats _stats;
    private readonly PgBoltMetrics _metrics;
    private readonly Action<string>? _onLeaseFreed;
    private readonly Func<string, bool>? _waitingForLease;
    private readonly IReadOnlyList<IJobFailureHandler> _failureHandlers;
    private readonly IJobArgsRedactor? _redactor;
    private readonly LogThrottle _retryLogs;
    private readonly Lock _lock = new();
    private readonly CancellationTokenSource _abort = new();
    private readonly Queue<Execution> _singleQueue = new();
    private readonly int _maxConcurrentAckSends;
    private List<Execution> _ackBuffer = [];
    private List<Execution>? _spareAckBuffer;
    private List<LeaseRef>? _spareLeaseBuffer;
    private ITimer? _ackTimer;
    private int _activeSends;
    private int _activeAckSends;
    private int _activeSingleSends;
    private int _inFlightAckCount;
    private TaskCompletionSource? _drained;
    private bool _stopped;
    private int _backoffWaits;

    public CompletionSink(Guid serverId, IServerStore store, ExecutionTable table, PgBoltServerOptions options,
        MonoClock clock, ILogger logger, OutcomeStats stats, PgBoltMetrics metrics, Action<string>? onLeaseFreed = null,
        Func<string, bool>? waitingForLease = null, IReadOnlyList<IJobFailureHandler>? failureHandlers = null,
        IJobArgsRedactor? redactor = null)
    {
        _serverId = serverId;
        _store = store;
        _table = table;
        _options = options;
        _clock = clock;
        _logger = logger;
        _stats = stats;
        _metrics = metrics;
        _onLeaseFreed = onLeaseFreed;
        _waitingForLease = waitingForLease;
        _failureHandlers = failureHandlers ?? [];
        _redactor = redactor;
        _maxConcurrentAckSends = Math.Clamp(options.MaxConcurrentOutcomeSends / 2, 1, 4);
        _retryLogs = new LogThrottle(clock, RetryLogPeriod);
    }

    internal int MaxConcurrentAckSends => _maxConcurrentAckSends;

    /// <summary>For tests, counts backoff waits that have started with their timer armed.</summary>
    internal int BackoffWaits => Volatile.Read(ref _backoffWaits);

    /// <summary>Number of pending and in-flight outcomes (ack buffer, queued singles, and active sends).</summary>
    internal int PendingCount
    {
        get
        {
            lock (_lock)
            {
                return _ackBuffer.Count + _inFlightAckCount + _singleQueue.Count + _activeSingleSends;
            }
        }
    }

    public void Start()
    {
        lock (_lock)
        {
            _ackTimer ??= _clock.Time.CreateTimer(static s => ((CompletionSink)s!).OnAckTimer(), this,
                Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            if (_ackBuffer.Count > 0)
                _ackTimer.Change(_options.AckFlushInterval, Timeout.InfiniteTimeSpan);
        }
    }

    public bool Complete(Execution execution, JobOutcome outcome)
    {
        execution.Outcome = outcome;
        lock (_lock)
        {
            if (_stopped)
            {
                if (execution.TryTransition(ExecutionState.Running, ExecutionState.Removed))
                    Drop(execution, DropReasons.Stopped);
                Log.OutcomeDiscardedSinkStopped(_logger, outcome.GetType().Name, execution.Job.Id);
                return false;
            }
            if (!execution.TryTransition(ExecutionState.Running, ExecutionState.OutcomePending))
            {
                Log.OutcomeDiscardedNotRunning(_logger, outcome.GetType().Name, execution.Job.Id, execution.State);
                return false;
            }
            EnqueueLocked(execution);
            return true;
        }
    }

    public void EnqueueRegistered(Execution execution)
    {
        lock (_lock)
        {
            if (_stopped)
            {
                if (execution.TryTransition(ExecutionState.OutcomePending, ExecutionState.Removed))
                    Drop(execution, DropReasons.Stopped);
                Log.OutcomeDiscardedSinkStopped(_logger, execution.Outcome?.GetType().Name, execution.Job.Id);
                return;
            }
            EnqueueLocked(execution);
        }
    }

    public async Task StopAsync(CancellationToken ct)
    {
        using var abort = ct.UnsafeRegister(static s => ((CancellationTokenSource)s!).Cancel(), _abort);
        while (true)
        {
            Task wait;
            int active;
            lock (_lock)
            {
                FlushAckLocked();
                active = _activeSends;
                if (active == 0)
                {
                    _stopped = true;
                    _ackTimer?.Dispose();
                    return;
                }
                _drained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                wait = _drained.Task;
            }
            try
            {
                await wait.WaitAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // In-flight sends are cancelled via _abort and remove their own entries; do not wait longer.
                await _abort.CancelAsync();
                Log.SinkStopCancelled(_logger, active);
                lock (_lock)
                {
                    DiscardAckBufferLocked();
                    DiscardSingleQueueLocked();
                    _stopped = true;
                    _ackTimer?.Dispose();
                }
                return;
            }
        }
    }

    private void EnqueueLocked(Execution execution)
    {
        if (execution.Outcome is JobOutcome.Ack)
        {
            _ackBuffer.Add(execution);
            // At an exhausted cluster limit, waiting for the ack timer would leave an otherwise idle queue stalled.
            if (_ackBuffer.Count >= _options.AckBatchSize || _waitingForLease?.Invoke(execution.Queue) == true)
            {
                FlushAckLocked();
            }
            else if (_ackBuffer.Count == 1)
            {
                _ackTimer?.Change(_options.AckFlushInterval, Timeout.InfiniteTimeSpan);
            }
            return;
        }
        if (_activeSingleSends < _options.MaxConcurrentOutcomeSends)
        {
            _activeSingleSends++;
            _activeSends++;
            ThreadPool.UnsafeQueueUserWorkItem(static s => _ = s.Sink.SendSingleAsync(s.Execution),
                (Sink: this, Execution: execution), preferLocal: false);
        }
        else
        {
            _singleQueue.Enqueue(execution);
        }
        // A cancel or failure may have freed the last local slot while successes for this queue remain buffered.
        FlushIdleAcksLocked(execution.Queue);
    }

    /// <summary>A fetch may have seen the cluster limit exhausted after an acknowledgment was buffered.</summary>
    internal void RecheckBufferedAcks(string queue)
    {
        lock (_lock)
        {
            FlushIdleAcksLocked(queue);
        }
    }

    private void FlushIdleAcksLocked(string queue)
    {
        if (_ackBuffer.Count == 0 || _waitingForLease?.Invoke(queue) != true)
        {
            return;
        }

        // Committing the batch frees cluster capacity only if it contains at least one job from this queue.
        foreach (var job in _ackBuffer)
        {
            if (job.Queue == queue)
            {
                FlushAckLocked();
                return;
            }
        }
    }

    private void OnAckTimer()
    {
        lock (_lock)
            FlushAckLocked();
    }

    private void FlushAckLocked()
    {
        if (_ackBuffer.Count == 0 || _activeAckSends >= _maxConcurrentAckSends)
        {
            return;
        }
        var batch = _ackBuffer;
        var count = batch.Count;
        _ackBuffer = _spareAckBuffer ?? new List<Execution>(Math.Min(_options.AckBatchSize, 1024));
        _spareAckBuffer = null;
        _ackTimer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        _inFlightAckCount += count;
        _activeAckSends++;
        _activeSends++;
        ThreadPool.UnsafeQueueUserWorkItem(static s => _ = s.Sink.SendAckBatchAsync(s.Batch, s.Count),
            (Sink: this, Batch: batch, Count: count), preferLocal: false);
    }

    /// <summary>
    /// When shutdown is canceled, sending has already stopped. Acknowledgments accepted since the last flush are dropped,
    /// logged as late outcomes and removed from the table. Their leases expire and the sweeper reclaims the jobs.
    /// </summary>
    private void DiscardAckBufferLocked()
    {
        foreach (var execution in _ackBuffer)
        {
            if (!execution.TryTransition(ExecutionState.OutcomePending, ExecutionState.Removed))
                continue;
            Drop(execution, DropReasons.Stopped);
            Log.AckDiscardedStopCancelled(_logger, nameof(JobOutcome.Ack), execution.Job.Id);
        }
        _ackBuffer.Clear();
        _ackTimer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }

    private void DiscardSingleQueueLocked()
    {
        while (_singleQueue.TryDequeue(out var execution))
        {
            if (!execution.TryTransition(ExecutionState.OutcomePending, ExecutionState.Removed))
            {
                continue;
            }
            Drop(execution, DropReasons.Stopped);
            Log.AckDiscardedStopCancelled(_logger, execution.Outcome?.GetType().Name ?? "unknown", execution.Job.Id);
        }
    }

    private void SendDone(int ackBatchCount = 0)
    {
        TaskCompletionSource? drained = null;
        lock (_lock)
        {
            if (ackBatchCount > 0)
            {
                _inFlightAckCount -= ackBatchCount;
                _activeAckSends--;
                if (!_stopped && !_abort.IsCancellationRequested && _ackBuffer.Count > 0)
                {
                    FlushAckLocked();
                }
            }
            if (--_activeSends == 0)
            {
                drained = _drained;
                _drained = null;
            }
        }
        drained?.TrySetResult();
    }

    private void SingleSendDone()
    {
        TaskCompletionSource? drained = null;
        lock (_lock)
        {
            if (_stopped || _abort.IsCancellationRequested)
            {
                DiscardSingleQueueLocked();
            }
            else if (_singleQueue.TryDequeue(out var next))
            {
                ThreadPool.UnsafeQueueUserWorkItem(static s => _ = s.Sink.SendSingleAsync(s.Execution),
                    (Sink: this, Execution: next), preferLocal: false);
                return;
            }

            _activeSingleSends--;
            if (--_activeSends == 0)
            {
                drained = _drained;
                _drained = null;
            }
        }
        drained?.TrySetResult();
    }

    private async Task SendAckBatchAsync(List<Execution> batch, int initialCount)
    {
        List<LeaseRef>? leases = null;
        var leasesSafeToReuse = true;
        try
        {
            var backoff = MinBackoff;
            var ambiguous = false;
            var pending = batch;
            while (true)
            {
                var inFlight = BeginAttempt(pending);
                if (inFlight.Count == 0)
                {
                    return;
                }
                IReadOnlyList<Guid> ackedIds;
                Task<IReadOnlyList<Guid>>? ackTask = null;
                try
                {
                    if (leases is null)
                    {
                        lock (_lock)
                        {
                            leases = _spareLeaseBuffer;
                            _spareLeaseBuffer = null;
                        }
                        leases ??= new List<LeaseRef>(inFlight.Count);
                    }
                    leases.Clear();
                    if (leases.Capacity < inFlight.Count)
                    {
                        leases.Capacity = inFlight.Count;
                    }
                    for (var i = 0; i < inFlight.Count; i++)
                    {
                        leases.Add(inFlight[i].Lease);
                    }
                    // LIFO: registration is disposed before CancellationTokenSource.
                    using var attempt = new CancellationTokenSource(RemainingBudget(inFlight), _clock.Time);
                    using var abortLink = _abort.Token.UnsafeRegister(static s => ((CancellationTokenSource)s!).Cancel(), attempt);
                    leasesSafeToReuse = false;
                    ackTask = _store.AckAsync(_serverId, leases, attempt.Token);
                    ackedIds = await ackTask.WaitAsync(attempt.Token);
                    leasesSafeToReuse = true;
                }
                catch (Exception error)
                {
                    if (ackTask is { IsCompleted: true } || ackTask is null)
                    {
                        leasesSafeToReuse = true;
                    }
                    else
                    {
                        // Store call may still read the list after WaitAsync timed out; do not reuse it.
                        leases = null;
                        leasesSafeToReuse = true;
                    }
                    if (!_abort.IsCancellationRequested)
                    {
                        _metrics.StorageError(StorageOperations.Ack);
                    }
                    ambiguous = true;
                    pending = await AfterFailureAsync(inFlight, error, backoff);
                    if (pending.Count == 0)
                    {
                        return;
                    }
                    backoff = Next(backoff);
                    continue;
                }

                // DB response received: subsequent failures are not storage errors and must not trigger retries.
                var acked = ackedIds.Count;
                var lost = acked < inFlight.Count;
                if (!lost)
                {
                    CountAllAcked(inFlight);
                }
                else
                {
                    var ids = ackedIds.ToHashSet();
                    CountAcked(inFlight, ids);
                    if (!ambiguous)
                    {
                        foreach (var (queue, count) in inFlight.Where(e => !ids.Contains(e.Job.Id)).CountBy(e => e.Queue))
                        {
                            _metrics.OutcomeDropped(queue, DropReasons.LeaseLost, count);
                        }
                    }
                }
                FinishAckBatch(inFlight);
                // Log last: entries are already removed and logger failures must not escape the send task.
                try
                {
                    if (lost && ambiguous)
                    {
                        Log.AckPartialAfterRetry(_logger, acked, inFlight.Count);
                    }
                    else if (lost)
                    {
                        Log.AckPartialLeaseLost(_logger, acked, inFlight.Count);
                    }
                }
                catch
                {
                    // DB response already accounted for; do not fail StopAsync via a logger exception.
                }
                return;
            }
        }
        finally
        {
            batch.Clear();
            if (leases is not null && leasesSafeToReuse)
            {
                leases.Clear();
            }
            lock (_lock)
            {
                _spareAckBuffer ??= batch;
                if (leases is not null && leasesSafeToReuse)
                {
                    _spareLeaseBuffer ??= leases;
                }
            }
            SendDone(initialCount);
        }
    }

    private async Task SendSingleAsync(Execution execution)
    {
        try
        {
            var backoff = MinBackoff;
            var ambiguous = false;
            while (true)
            {
                if (!BeginSingleAttempt(execution))
                {
                    return;
                }
                bool applied;
                JobOutcome.Fail? terminalFailure = null;
                try
                {
                    // LIFO: registration is disposed before CancellationTokenSource.
                    using var attempt = new CancellationTokenSource(RemainingSingleBudget(execution), _clock.Time);
                    using var abortLink = _abort.Token.UnsafeRegister(static s => ((CancellationTokenSource)s!).Cancel(), attempt);
                    (applied, terminalFailure) = await SendOutcomeAsync(execution, attempt.Token);
                }
                catch (Exception error)
                {
                    if (!_abort.IsCancellationRequested)
                    {
                        _metrics.StorageError(StorageOperations.Outcome);
                    }
                    ambiguous = true;
                    if (!await AfterSingleFailureAsync(execution, error, backoff))
                    {
                        return;
                    }
                    backoff = Next(backoff);
                    continue;
                }

                // DB response received: subsequent failures are not storage errors and must not trigger retries.
                if (!applied && !ambiguous)
                {
                    _metrics.OutcomeDropped(execution.Queue, DropReasons.LeaseLost);
                }
                Finish(execution);
                if (terminalFailure is { } fail)
                {
                    await HandleTerminalFailureAsync(execution, fail);
                }
                // Log last: entry is already removed and logger failures must not escape the send task.
                try
                {
                    if (!applied && ambiguous)
                    {
                        Log.OutcomeLeaseNotFoundAfterRetry(_logger, execution.Outcome!.GetType().Name, execution.Job.Id);
                    }
                    else if (!applied)
                    {
                        Log.OutcomeDiscardedLeaseLost(_logger, execution.Outcome!.GetType().Name, execution.Job.Id);
                    }
                }
                catch
                {
                    // DB response already accounted for; do not fail StopAsync via a logger exception.
                }
                return;
            }
        }
        finally
        {
            SingleSendDone();
        }
    }

    /// <returns>True if the outcome was applied, or false for LeaseLost, plus the failure when terminally failed.</returns>
    /// <remarks>ct is the attempt token. WaitAsync also ends the wait when the store call ignores cancellation.</remarks>
    private async Task<(bool Applied, JobOutcome.Fail? TerminalFailure)> SendOutcomeAsync(Execution execution, CancellationToken ct)
    {
        var job = execution.Job;
        switch (execution.Outcome)
        {
            case JobOutcome.Retry r:
                var retried = await _store.RetryAsync(job.Id, job.LeaseId, _serverId, r.Delay, r.Kind, r.Message, r.Exception, ct).WaitAsync(ct);
                return (RecordOutcome(execution, retried) != FailOutcome.LeaseLost, null);
            case JobOutcome.Fail f:
                var failed = await _store.FailAsync(job.Id, job.LeaseId, _serverId, f.Kind, f.Message, f.Exception, ct).WaitAsync(ct);
                var recorded = RecordOutcome(execution, failed);
                return (recorded != FailOutcome.LeaseLost, recorded == FailOutcome.Failed ? f : null);
            case JobOutcome.ConfirmCancel c:
                return (await _store.ConfirmCancelAsync(job.Id, job.LeaseId, _serverId, c.Message, ct).WaitAsync(ct) != FailOutcome.LeaseLost, null);
            case JobOutcome.Release r:
                return (await _store.ReleaseAsync(job.Id, job.LeaseId, _serverId, r.Ran, message: null, ct).WaitAsync(ct) != ReleaseOutcome.LeaseLost, null);
            default:
                throw new InvalidOperationException($"Outcome {execution.Outcome?.GetType().Name ?? "null"} cannot be sent individually.");
        }
    }

    private async Task HandleTerminalFailureAsync(Execution execution, JobOutcome.Fail fail)
    {
        var job = execution.Job;
        if (_failureHandlers.Count > 0)
        {
            var context = new JobFailureContext(
                new JobId(job.Id),
                job.Type,
                execution.Queue,
                job.Attempt,
                job.MaxAttempts,
                fail.Message,
                fail.Exception,
                fail.Kind.ToString(),
                job.BatchId is { } batchId ? new BatchId(batchId) : null,
                job.Headers,
                _clock.Time.GetUtcNow());

            for (var i = 0; i < _failureHandlers.Count; i++)
            {
                try
                {
                    await _failureHandlers[i].OnJobFailedAsync(context, _abort.Token);
                }
                catch (Exception e)
                {
                    try
                    {
                        Log.FailureHandlerFailed(_logger, e, job.Id, job.Type);
                    }
                    catch
                    {
                        // Logger failure must not disrupt terminal failure handling.
                    }
                }
            }
        }

        if (_options.DeadLetterQueue is { } dlq && !string.Equals(execution.Queue, dlq, StringComparison.Ordinal))
        {
            try
            {
                var headers = job.Headers is not null
                    ? new Dictionary<string, string>(job.Headers, StringComparer.Ordinal)
                    : new Dictionary<string, string>(StringComparer.Ordinal);
                headers["x-pgbolt-dlq-source-queue"] = execution.Queue;
                headers["x-pgbolt-dlq-original-job-id"] = job.Id.ToString();
                headers["x-pgbolt-dlq-failure-kind"] = fail.Kind.ToString();
                if (fail.Message is { } message)
                {
                    headers["x-pgbolt-dlq-error"] = _redactor is not null
                        ? OutcomeClassifier.RedactSafe(_redactor, job.Type, message)
                        : message;
                }
                await _store.EnqueueDeadLetterAsync(job, dlq, headers, fail.Kind, fail.Message, _abort.Token);
            }
            catch (Exception e)
            {
                try
                {
                    Log.DeadLetterEnqueueFailed(_logger, e, job.Id, job.Type, dlq);
                }
                catch
                {
                    // Logger failure must not disrupt sink completion.
                }
            }
        }
    }

    /// <summary>Fast path when all leases in the batch were acknowledged: avoids HashSet and LINQ, and dictionary for a single queue.</summary>
    private void CountAllAcked(List<Execution> inFlight)
    {
        if (inFlight.Count == 0)
        {
            return;
        }
        var firstQueue = inFlight[0].Queue;
        var singleQueue = true;
        for (var i = 1; i < inFlight.Count; i++)
        {
            if (!string.Equals(inFlight[i].Queue, firstQueue, StringComparison.Ordinal))
            {
                singleQueue = false;
                break;
            }
        }
        if (singleQueue)
        {
            _stats.Record(_serverId, firstQueue, succeeded: inFlight.Count);
            return;
        }
        var byQueue = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var e in inFlight)
        {
            ref var count = ref CollectionsMarshal.GetValueRefOrAddDefault(byQueue, e.Queue, out _);
            count++;
        }
        foreach (var (queue, count) in byQueue)
        {
            _stats.Record(_serverId, queue, succeeded: count);
        }
    }

    /// <summary>Counts only job_id values confirmed in the ack response, grouped by execution queue.</summary>
    private void CountAcked(List<Execution> inFlight, HashSet<Guid> acked)
    {
        if (acked.Count == 0)
            return;
        foreach (var (queue, count) in inFlight.Where(e => acked.Contains(e.Job.Id)).CountBy(e => e.Queue))
            _stats.Record(_serverId, queue, succeeded: count);
    }

    /// <summary>Counts retry and fail according to the store response. Cancelled and LeaseLost are excluded.</summary>
    private FailOutcome RecordOutcome(Execution execution, FailOutcome answer)
    {
        if (answer == FailOutcome.Retried)
            _stats.Record(_serverId, execution.Queue, retried: 1);
        else if (answer == FailOutcome.Failed)
            _stats.Record(_serverId, execution.Queue, failed: 1);
        return answer;
    }

    private bool BeginSingleAttempt(Execution execution)
    {
        if (execution.OutcomeFirstAttemptAt == 0)
        {
            execution.OutcomeFirstAttemptAt = _clock.Now;
        }
        if (execution.TryTransition(ExecutionState.OutcomePending, ExecutionState.OutcomeInFlight))
        {
            return true;
        }
        Log.OutcomeNotSentExecutionState(_logger, execution.Job.Id, execution.State);
        return false;
    }

    /// <summary>
    /// Moves each entry from OutcomePending to OutcomeInFlight in-place. Skips entries already removed by the heartbeat.
    /// </summary>
    private List<Execution> BeginAttempt(List<Execution> executions)
    {
        var write = 0;
        var now = _clock.Now;
        for (var i = 0; i < executions.Count; i++)
        {
            var execution = executions[i];
            if (execution.OutcomeFirstAttemptAt == 0)
            {
                execution.OutcomeFirstAttemptAt = now;
            }
            if (execution.TryTransition(ExecutionState.OutcomePending, ExecutionState.OutcomeInFlight))
            {
                executions[write++] = execution;
            }
            else
            {
                Log.OutcomeNotSentExecutionState(_logger, execution.Job.Id, execution.State);
            }
        }
        if (write < executions.Count)
        {
            executions.RemoveRange(write, executions.Count - write);
        }
        return executions;
    }

    private TimeSpan RemainingSingleBudget(Execution execution)
    {
        var left = _options.LeaseDuration - _clock.Elapsed(execution.OutcomeFirstAttemptAt);
        return left > TimeSpan.Zero ? left : TimeSpan.Zero;
    }

    /// <summary>
    /// Attempt timeout is the remaining LeaseDuration budget from the first send attempt. An ack batch uses the smallest
    /// remaining budget among its entries. The timeout is never negative; zero yields an already-canceled token.
    /// </summary>
    private TimeSpan RemainingBudget(List<Execution> executions)
    {
        var remaining = _options.LeaseDuration;
        foreach (var execution in executions)
        {
            var left = _options.LeaseDuration - _clock.Elapsed(execution.OutcomeFirstAttemptAt);
            if (left < remaining)
                remaining = left;
        }
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    private void Finish(Execution execution)
    {
        if (!execution.TryTransition(ExecutionState.OutcomeInFlight, ExecutionState.Removed))
            return;
        _table.Remove(execution);
        NotifyLeaseFreed(execution.Queue);
    }

    /// <summary>Removes all acknowledged entries first, then notifies <c>_onLeaseFreed</c> once per distinct queue.</summary>
    private void FinishAckBatch(List<Execution> inFlight)
    {
        string? singleQueue = null;
        var hasSingle = false;
        HashSet<string>? queues = null;

        foreach (var execution in inFlight)
        {
            if (!execution.TryTransition(ExecutionState.OutcomeInFlight, ExecutionState.Removed))
            {
                continue;
            }
            _table.Remove(execution);
            if (_onLeaseFreed is null)
            {
                continue;
            }
            if (!hasSingle)
            {
                singleQueue = execution.Queue;
                hasSingle = true;
            }
            else if (queues is null && !string.Equals(singleQueue, execution.Queue, StringComparison.Ordinal))
            {
                queues = new HashSet<string>(StringComparer.Ordinal) { singleQueue!, execution.Queue };
            }
            else
            {
                queues?.Add(execution.Queue);
            }
        }

        if (_onLeaseFreed is null || !hasSingle)
        {
            return;
        }
        if (queues is null)
        {
            NotifyLeaseFreed(singleQueue!);
            return;
        }
        foreach (var queue in queues)
        {
            NotifyLeaseFreed(queue);
        }
    }

    private void NotifyLeaseFreed(string queue)
    {
        try
        {
            _onLeaseFreed?.Invoke(queue);
        }
        catch (Exception e)
        {
            // Outcome already applied: notification failure must not trigger a resend.
            Log.LeaseFreedNotificationFailed(_logger, e, queue);
        }
    }

    private async Task<bool> AfterSingleFailureAsync(Execution execution, Exception error, TimeSpan backoff)
    {
        execution.TryTransition(ExecutionState.OutcomeInFlight, ExecutionState.OutcomePending);
        var elapsed = _clock.Elapsed(execution.OutcomeFirstAttemptAt);
        if (_abort.IsCancellationRequested || elapsed >= _options.LeaseDuration)
        {
            Abandon(execution, error);
            return false;
        }
        if (!await WaitForRetryAsync(1, error, backoff, _options.LeaseDuration - elapsed))
        {
            Abandon(execution, error);
            return false;
        }
        return true;
    }

    /// <returns>Entries to retry after backoff. An empty collection means sending is complete.</returns>
    private async Task<List<Execution>> AfterFailureAsync(List<Execution> inFlight, Exception error, TimeSpan backoff)
    {
        var write = 0;
        var budgetLeft = TimeSpan.MaxValue;
        for (var i = 0; i < inFlight.Count; i++)
        {
            var execution = inFlight[i];
            execution.TryTransition(ExecutionState.OutcomeInFlight, ExecutionState.OutcomePending);
            var elapsed = _clock.Elapsed(execution.OutcomeFirstAttemptAt);
            if (_abort.IsCancellationRequested || elapsed >= _options.LeaseDuration)
            {
                Abandon(execution, error);
                continue;
            }
            inFlight[write++] = execution;
            var left = _options.LeaseDuration - elapsed;
            if (left < budgetLeft)
            {
                budgetLeft = left;
            }
        }
        if (write < inFlight.Count)
        {
            inFlight.RemoveRange(write, inFlight.Count - write);
        }
        if (inFlight.Count == 0)
        {
            return inFlight;
        }
        if (!await WaitForRetryAsync(inFlight.Count, error, backoff, budgetLeft))
        {
            foreach (var execution in inFlight)
            {
                Abandon(execution, error);
            }
            inFlight.Clear();
        }
        return inFlight;
    }

    private async Task<bool> WaitForRetryAsync(int count, Exception error, TimeSpan backoff, TimeSpan budgetLeft)
    {
        var delay = backoff < budgetLeft ? backoff : budgetLeft;
        if (_retryLogs.TryEnter())
        {
            Log.OutcomeSendFailedRetrying(_logger, error, count, delay);
        }
        try
        {
            var wait = Task.Delay(delay, _clock.Time, _abort.Token);
            Interlocked.Increment(ref _backoffWaits);
            await wait;
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    private void Abandon(Execution execution, Exception error)
    {
        if (!execution.TryTransition(ExecutionState.OutcomePending, ExecutionState.Removed))
            return;
        var stopped = _abort.IsCancellationRequested;
        Drop(execution, stopped ? DropReasons.Stopped : DropReasons.SendTimeout);
        if (stopped)
            Log.OutcomeNotSentStopCancelled(_logger, error, execution.Job.Id);
        else
            Log.OutcomeSendBudgetExceeded(_logger, error, execution.Job.Id, _options.LeaseDuration);
    }

    /// <summary>
    /// Removes an entry this caller marked Removed without applying the outcome. Records the metric before logging.
    /// </summary>
    private void Drop(Execution execution, string reason)
    {
        _table.Remove(execution);
        _metrics.OutcomeDropped(execution.Queue, reason);
    }

    private static TimeSpan Next(TimeSpan backoff) => backoff * 2 < MaxBackoff ? backoff * 2 : MaxBackoff;

    private static partial class Log
    {
        [LoggerMessage(EventId = 4000, EventName = nameof(OutcomeDiscardedSinkStopped), Level = LogLevel.Warning,
            Message = "PgBolt: outcome {Outcome} of job {JobId} discarded: completion sink is stopped.")]
        internal static partial void OutcomeDiscardedSinkStopped(ILogger logger, string? outcome, Guid jobId);

        [LoggerMessage(EventId = 4001, EventName = nameof(OutcomeDiscardedNotRunning), Level = LogLevel.Warning,
            Message = "PgBolt: outcome {Outcome} of job {JobId} discarded: execution is {State} (abandoned or lease lost).")]
        internal static partial void OutcomeDiscardedNotRunning(ILogger logger, string outcome, Guid jobId, ExecutionState state);

        [LoggerMessage(EventId = 4002, EventName = nameof(SinkStopCancelled), Level = LogLevel.Warning,
            Message = "PgBolt: completion sink stop was cancelled; {Count} outcome send(s) aborted.")]
        internal static partial void SinkStopCancelled(ILogger logger, int count);

        [LoggerMessage(EventId = 4003, EventName = nameof(AckDiscardedStopCancelled), Level = LogLevel.Warning,
            Message = "PgBolt: outcome {Outcome} of job {JobId} discarded: completion sink stop was cancelled; its lease will expire.")]
        internal static partial void AckDiscardedStopCancelled(ILogger logger, string outcome, Guid jobId);

        [LoggerMessage(EventId = 4004, EventName = nameof(AckPartialAfterRetry), Level = LogLevel.Information,
            Message = "PgBolt: ack affected {Acked} of {Count} jobs after a failed attempt; the rest was probably already applied.")]
        internal static partial void AckPartialAfterRetry(ILogger logger, int acked, int count);

        [LoggerMessage(EventId = 4005, EventName = nameof(AckPartialLeaseLost), Level = LogLevel.Warning,
            Message = "PgBolt: ack affected {Acked} of {Count} jobs; lease of the rest was lost.")]
        internal static partial void AckPartialLeaseLost(ILogger logger, int acked, int count);

        [LoggerMessage(EventId = 4006, EventName = nameof(OutcomeLeaseNotFoundAfterRetry), Level = LogLevel.Information,
            Message = "PgBolt: outcome {Outcome} of job {JobId}: lease not found after a failed attempt; the outcome was probably already applied.")]
        internal static partial void OutcomeLeaseNotFoundAfterRetry(ILogger logger, string outcome, Guid jobId);

        [LoggerMessage(EventId = 4007, EventName = nameof(OutcomeDiscardedLeaseLost), Level = LogLevel.Warning,
            Message = "PgBolt: outcome {Outcome} of job {JobId} discarded: lease was lost.")]
        internal static partial void OutcomeDiscardedLeaseLost(ILogger logger, string outcome, Guid jobId);

        [LoggerMessage(EventId = 4008, EventName = nameof(OutcomeNotSentExecutionState), Level = LogLevel.Debug,
            Message = "PgBolt: outcome of job {JobId} is not sent: execution is {State}.")]
        internal static partial void OutcomeNotSentExecutionState(ILogger logger, Guid jobId, ExecutionState state);

        [LoggerMessage(EventId = 4009, EventName = nameof(LeaseFreedNotificationFailed), Level = LogLevel.Error,
            Message = "PgBolt: lease-freed notification for queue {Queue} failed.")]
        internal static partial void LeaseFreedNotificationFailed(ILogger logger, Exception e, string queue);

        [LoggerMessage(EventId = 4010, EventName = nameof(OutcomeSendFailedRetrying), Level = LogLevel.Warning,
            Message = "PgBolt: sending outcome of {Count} job(s) failed; retrying in {Delay}.")]
        internal static partial void OutcomeSendFailedRetrying(ILogger logger, Exception error, int count, TimeSpan delay);

        [LoggerMessage(EventId = 4011, EventName = nameof(OutcomeNotSentStopCancelled), Level = LogLevel.Warning,
            Message = "PgBolt: outcome of job {JobId} was not sent before stop was cancelled; its lease will expire.")]
        internal static partial void OutcomeNotSentStopCancelled(ILogger logger, Exception error, Guid jobId);

        [LoggerMessage(EventId = 4012, EventName = nameof(OutcomeSendBudgetExceeded), Level = LogLevel.Error,
            Message = "PgBolt: outcome of job {JobId} was not sent within {Budget}; the execution is dropped, its lease will expire.")]
        internal static partial void OutcomeSendBudgetExceeded(ILogger logger, Exception error, Guid jobId, TimeSpan budget);

        [LoggerMessage(EventId = 4013, EventName = nameof(FailureHandlerFailed), Level = LogLevel.Warning,
            Message = "PgBolt: failure handler threw while handling terminally failed job {JobId} ({JobType}).")]
        internal static partial void FailureHandlerFailed(ILogger logger, Exception error, Guid jobId, string jobType);

        [LoggerMessage(EventId = 4014, EventName = nameof(DeadLetterEnqueueFailed), Level = LogLevel.Error,
            Message = "PgBolt: failed to enqueue dead-letter copy of job {JobId} ({JobType}) onto queue {DeadLetterQueue}.")]
        internal static partial void DeadLetterEnqueueFailed(ILogger logger, Exception error, Guid jobId, string jobType, string deadLetterQueue);
    }
}
