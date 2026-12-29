using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Maps dashboard endpoint exceptions to an error page or fragment with the appropriate status (§10).</summary>
internal sealed partial class DashboardErrorFilter(ILogger<DashboardErrorFilter> logger) : IEndpointFilter
{
    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var http = context.HttpContext;
        try
        {
            return await next(context);
        }
        catch (Exception e) when (!(e is OperationCanceledException && http.RequestAborted.IsCancellationRequested))
        {
            var lang = http.RequestServices.GetService<PgBoltDashboardOptions>()?.Language ?? DashboardLanguage.English;
            var (status, message) = Classify(e, lang);
            if (status >= 500)
                Log.DashboardRequestFailed(logger, e, http.Request.Method, http.Request.Path);
            return await DashboardView.ErrorAsync(http, status, message);
        }
    }

    internal static (int Status, string Message) Classify(Exception e, DashboardLanguage lang) => e switch
    {
        DashboardNotFoundException => (404, e.Message),
        DashboardBadRequestException or BadHttpRequestException or InvalidDataException => (400, e.Message),
        JsonException => (400, DashboardText.InvalidJson(lang)),
        DashboardOverloadedException => (503, e.Message),
        PostgresException { SqlState: "57014" } => (503, DashboardText.QueryTimeoutError(lang)),
        PostgresException { SqlState: var state } when state.StartsWith("08", StringComparison.Ordinal)
            || state.StartsWith("57P0", StringComparison.Ordinal) || state == "53300" => (503, DashboardText.DbUnavailable(lang)),
        PostgresException => (500, DashboardText.InternalError(lang, e)),
        NpgsqlException => (503, DashboardText.DbUnavailable(lang)),
        _ => (500, DashboardText.InternalError(lang, e)),
    };

    internal static void LogRequestFailed(ILogger logger, Exception e, string method, PathString path) =>
        Log.DashboardRequestFailed(logger, e, method, path);

    private static partial class Log
    {
        [LoggerMessage(EventId = 7101, EventName = nameof(DashboardRequestFailed), Level = LogLevel.Error,
            Message = "PgBolt dashboard: {Method} {Path} failed.")]
        internal static partial void DashboardRequestFailed(ILogger logger, Exception e, string method, PathString path);
    }
}
