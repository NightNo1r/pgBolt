namespace PgBolt.Dashboard.Endpoints;

/// <summary>Invalid cursor or query parameter (400).</summary>
internal sealed class DashboardBadRequestException(string message) : Exception(message);

/// <summary>Missing job, batch or schedule (404).</summary>
internal sealed class DashboardNotFoundException(string message) : Exception(message);

/// <summary>Dashboard query concurrency limit reached (503).</summary>
internal sealed class DashboardOverloadedException(string message) : Exception(message);
