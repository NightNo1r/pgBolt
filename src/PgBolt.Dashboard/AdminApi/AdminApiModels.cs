namespace PgBolt.Dashboard.AdminApi;

internal sealed record ApiErrorResponse(string Error);

internal sealed record ApiTotalsDto(long Scheduled, long Enqueued, long Processing, long Awaiting);

internal sealed record ApiHourSummaryDto(long Succeeded, long Failed, long Retried);

internal sealed record ApiThroughputPointDto(DateTime BucketUtc, long Succeeded, long Failed, long Retried);

internal sealed record ApiOverviewResponse(
    ApiTotalsDto Totals,
    int LiveServers,
    string StatsFreshness,
    ApiHourSummaryDto LastHourSummary,
    IReadOnlyList<ApiThroughputPointDto> LastHour);

internal sealed record ApiQueueDto(
    string Name,
    long Scheduled,
    long Enqueued,
    long Processing,
    long Awaiting,
    int Servers,
    DateTime? MeasuredAt,
    double? OldestReadySeconds,
    int? Leased,
    int? EffectiveMaxConcurrency,
    int? EffectiveWeight,
    bool Paused,
    bool ExplicitlyPaused,
    double? ClusterMaxJobsPerSecond);

internal sealed record ApiJobEventDto(
    string Kind,
    DateTimeOffset At,
    Guid? ServerId,
    int? Attempt,
    string? Message,
    string? Exception);

internal sealed record ApiJobResponse(
    Guid Id,
    string Name,
    string Queue,
    string State,
    short Priority,
    int Attempt,
    int MaxAttempts,
    DateTimeOffset CreatedAt,
    DateTimeOffset? RunAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt,
    Guid? ServerId,
    string? UniqueKey,
    bool CancellationRequested,
    string? CancelReason,
    int? Progress,
    string? ProgressMessage,
    string Args,
    string? Headers,
    Guid? ParentId,
    Guid? ParentBatchId,
    Guid? BatchId,
    string? Continuation,
    string? RecurringJobId,
    DateTimeOffset? ScheduledAt,
    IReadOnlyList<ApiJobEventDto> Events);

internal sealed record ApiJobListRowDto(
    Guid Id,
    string Type,
    string Queue,
    short Priority,
    int Attempt,
    int MaxAttempts,
    DateTime CreatedAt,
    DateTime? FinishedAt,
    string? EventKind,
    string? Message);

internal sealed record ApiFailedJobsResponse(
    IReadOnlyList<ApiJobListRowDto> Items,
    string? Next,
    DateTimeOffset? ScannedTo);

internal sealed record ApiBatchResponse(
    Guid Id,
    string State,
    int Total,
    int Succeeded,
    int Failed,
    int Cancelled,
    string? Condition,
    bool CancellationRequested,
    DateTimeOffset CreatedAt,
    DateTimeOffset? FinishedAt,
    Guid? ParentId,
    Guid? ParentBatchId);

internal sealed record ApiRecurringDto(
    string Id,
    string Type,
    string Cron,
    string TimeZone,
    string? Owner,
    bool Paused,
    DateTime? NextFireAt,
    DateTime? LastFireAt,
    Guid? LastJobId,
    string? LastError);

internal sealed record ApiRecurringListResponse(
    IReadOnlyList<ApiRecurringDto> Items,
    string? Next);

internal sealed record ApiAuditEntryDto(
    long Id,
    DateTimeOffset At,
    string Actor,
    string Action,
    string TargetType,
    string? TargetId,
    string? ClientIp,
    string? TraceId,
    string? Details);

internal sealed record ApiAuditListResponse(
    IReadOnlyList<ApiAuditEntryDto> Items,
    long? NextBeforeId);

internal sealed record ApiRateLimitRequest(double? MaxJobsPerSecond);

internal sealed record ApiCancelRequest(string? Reason);

internal sealed record ApiRescheduleRequest(DateTimeOffset? RunAt, double? DelaySeconds);

internal sealed record ApiFailedFilterRequest(
    string? Queue,
    string? Type,
    DateTimeOffset? From,
    DateTimeOffset? To,
    int? Limit,
    Guid? BatchId = null);

internal sealed record ApiActionResult(bool Ok, string Result, Guid? Id = null, int? Count = null, int? Skipped = null);
