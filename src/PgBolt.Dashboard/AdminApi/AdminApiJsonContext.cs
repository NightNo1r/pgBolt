using System.Text.Json.Serialization;

namespace PgBolt.Dashboard.AdminApi;

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(ApiErrorResponse))]
[JsonSerializable(typeof(ApiOverviewResponse))]
[JsonSerializable(typeof(IReadOnlyList<ApiQueueDto>))]
[JsonSerializable(typeof(ApiJobResponse))]
[JsonSerializable(typeof(ApiFailedJobsResponse))]
[JsonSerializable(typeof(ApiBatchResponse))]
[JsonSerializable(typeof(ApiRecurringListResponse))]
[JsonSerializable(typeof(ApiAuditListResponse))]
[JsonSerializable(typeof(ApiRateLimitRequest))]
[JsonSerializable(typeof(ApiCancelRequest))]
[JsonSerializable(typeof(ApiRescheduleRequest))]
[JsonSerializable(typeof(ApiFailedFilterRequest))]
[JsonSerializable(typeof(ApiActionResult))]
internal sealed partial class AdminApiJsonContext : JsonSerializerContext;
