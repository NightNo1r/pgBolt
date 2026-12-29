using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Components.Parts;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Forms;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Rendered section of <see cref="EnqueuePage"/>.</summary>
[System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
public enum EnqueuePart
{
    /// <summary>Full enqueue page.</summary>
    Page,
    /// <summary>Submission result fragment.</summary>
    Result,
    /// <summary>Form or JSON editor body fragment.</summary>
    Body,
}

/// <summary>
/// Manual job enqueue endpoints (§8): schema-generated form or raw JSON validated against the schema subset and
/// submitted via <see cref="IJobClient.EnqueueAsync(string, JsonElement, EnqueueOptions?, CancellationToken)"/>.
/// </summary>
internal static class EnqueueEndpoints
{
    public static void Map(RouteGroupBuilder g, ILogger logger)
    {
        DashboardRoutes.Get(g, "/types/enqueue", GetPageAsync, policyMask: DashboardCapabilities.Enqueue);
        DashboardRoutes.Post(g, "/actions/types/json", PostJsonAsync, DashboardCapability.Enqueue);
        DashboardRoutes.Post(g, "/actions/types/enqueue", (string? name, HttpContext http,
            DashboardStore store, IJobClient client) => PostEnqueueAsync(name, http, store, client, logger),
            DashboardCapability.Enqueue);
    }

    private static async Task<IResult> GetPageAsync(string? name, string? mode, HttpContext http, DashboardStore store)
    {
        if (mode is not (null or "form" or "json"))
            throw new DashboardBadRequestException($"invalid mode: {mode}");
        var type = await FindAsync(store, name, http.RequestAborted) ?? throw NotFound(name);
        var fields = SchemaForm.TryBuild(type.ArgsSchemaJson);
        return await RenderAsync(http, EnqueuePart.Page, type, fields, mode == "json" || fields is null ? "{}" : null);
    }

    private static async Task<IResult> PostJsonAsync(string? name, HttpContext http, DashboardStore store)
    {
        var ct = http.RequestAborted;
        var lang = Lang(http);
        var maxBytes = MaxBodyBytes(http);
        var form = await ReadBoundedFormAsync(http, maxBytes, lang, ct);
        var type = await FindAsync(store, name, ct) ?? throw NotFound(name);
        var fields = SchemaForm.TryBuild(type.ArgsSchemaJson);
        var json = form.TryGetValue("json", out var current) ? current.ToString()
            : fields is null ? "{}"
            : FormArgs.Read(fields, form, bestEffort: true, lang).Args.ToJsonString(JobCard.Indented);
        if (Encoding.UTF8.GetByteCount(json) > maxBytes)
            throw new DashboardBadRequestException(DashboardText.PayloadTooLarge(lang, maxBytes));
        return await RenderAsync(http, EnqueuePart.Body, type, fields, json);
    }

    private static async Task<IResult> PostEnqueueAsync(string? name, HttpContext http,
        DashboardStore store, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var lang = Lang(http);
        var maxBytes = MaxBodyBytes(http);
        var form = await ReadBoundedFormAsync(http, maxBytes, lang, ct);

        var type = await FindAsync(store, name, ct);
        if (type is null)
        {
            var unknown = DashboardText.NotifTypeNotPublished(lang, name!);
            ActionEndpoints.Log(logger, http, "enqueue", $"type {name}", unknown);
            return await DashboardView.PageAsync<EnqueueResultView>(http, "", new Dictionary<string, object?>
            {
                [nameof(EnqueueResultView.Message)] = unknown,
            }, partial: true);
        }
        var fields = SchemaForm.TryBuild(type.ArgsSchemaJson);
        string? json = fields is null || form.ContainsKey("json") ? form["json"].ToString() : null;
        if (json is not null && Encoding.UTF8.GetByteCount(json) > maxBytes)
        {
            List<FieldError> sizeError = [new("json", DashboardText.PayloadTooLarge(lang, maxBytes))];
            return await RenderAsync(http, EnqueuePart.Result, type, fields, json, form, sizeError, status: 400);
        }
        var (document, errors) = ReadArgs(fields, form, json, lang);
        using var _ = document;
        if (json is null && document is not null && Encoding.UTF8.GetByteCount(document.RootElement.GetRawText()) > maxBytes)
        {
            List<FieldError> sizeError = [new("options", DashboardText.PayloadTooLarge(lang, maxBytes))];
            return await RenderAsync(http, EnqueuePart.Result, type, fields, json, form, sizeError, status: 400);
        }
        var options = ReadOptions(form, errors, lang);
        if (errors.Count > 0)
            return await RenderAsync(http, EnqueuePart.Result, type, fields, json, form, errors, status: 400);

        string message;
        Guid? jobId = null;
        try
        {
            var result = await client.EnqueueAsync(type.Name, document!.RootElement, options, ct);
            (message, jobId) = result switch
            {
                { Created: true, Id: { } id } => (DashboardText.NotifJobEnqueued(lang), id.Value),
                { Id: { } id } => (DashboardText.NotifActiveJobExists(lang), id.Value),
                _ => (DashboardText.NotifUniqueKeyJustFinished(lang), (Guid?)null),
            };
        }
        catch (UnknownJobException e)
        {
            message = DashboardText.NotifTypeNotPublished(lang, e.JobName);
        }
        catch (ArgumentException e)
        {
            errors.Add(new(options.UniqueKey is null ? "options" : "uniqueKey", e.Message));
            return await RenderAsync(http, EnqueuePart.Result, type, fields, json, form, errors, status: 400);
        }
        ActionEndpoints.Log(logger, http, "enqueue", $"type {type.Name}", jobId is { } job ? $"{message} {job}" : message);
        await DashboardActionLog.WriteAuditAsync(http, "job.enqueue", "type", type.Name,
            jobId is { } createdId ? $"jobId={createdId},result={message}" : message, ct);
        return await RenderAsync(http, EnqueuePart.Result, type, fields, json, form, errors, message, jobId);
    }

    private static int MaxBodyBytes(HttpContext http) =>
        http.RequestServices.GetService<PgBoltDashboardOptions>()?.MaxEnqueueBodyBytes ?? 256 * 1024;

    private static DashboardLanguage Lang(HttpContext http) =>
        http.RequestServices.GetService<PgBoltDashboardOptions>()?.Language ?? DashboardLanguage.English;

    private static async Task<JobTypeRow?> FindAsync(DashboardStore store, string? name, CancellationToken ct) =>
        string.IsNullOrEmpty(name) ? throw new DashboardBadRequestException("name is required") : await store.GetJobTypeAsync(name, ct);

    private static DashboardNotFoundException NotFound(string? name) => new($"job type {name} not found");

    private static (JsonDocument? Document, List<FieldError> Errors) ReadArgs(IReadOnlyList<FormField>? fields, IFormCollection form,
        string? json, DashboardLanguage lang)
    {
        if (json is null)
        {
            var (doc, readErrors) = FormArgs.ReadDocument(fields!, form, lang);
            var validated = ArgsValidator.Validate(fields!, doc.RootElement, lang);
            var errors = new List<FieldError>(readErrors.Count + validated.Count);
            HashSet<string>? readErrorPaths = null;
            if (readErrors.Count > 0)
            {
                readErrorPaths = new HashSet<string>(readErrors.Count, StringComparer.Ordinal);
                foreach (var error in readErrors)
                {
                    readErrorPaths.Add(error.Path);
                    errors.Add(error with { Path = "args." + error.Path });
                }
            }
            foreach (var error in validated)
            {
                if (readErrorPaths is null || !readErrorPaths.Contains(error.Path))
                {
                    errors.Add(error with { Path = "args." + error.Path });
                }
            }
            return (doc, errors);
        }

        JsonDocument parsed;
        try
        {
            parsed = JsonDocument.Parse(json);
        }
        catch (JsonException)
        {
            return (null, [new("json", DashboardText.InvalidJson(lang))]);
        }
        var schemaErrors = fields is null ? [] : ArgsValidator.Validate(fields, parsed.RootElement, lang);
        var jsonErrors = new List<FieldError>(schemaErrors.Count);
        foreach (var e in schemaErrors)
            jsonErrors.Add(new FieldError("json", e.Path.Length == 0 ? e.Message : $"{e.Path}: {e.Message}"));
        return (parsed, jsonErrors);
    }

    internal static async Task<IFormCollection> ReadBoundedFormAsync(HttpContext http, int maxBytes, DashboardLanguage lang, CancellationToken ct)
    {
        if (http.Request.ContentLength > maxBytes)
            throw new DashboardBadRequestException(DashboardText.PayloadTooLarge(lang, maxBytes));
        if (http.Features.Get<IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } bodySize)
            bodySize.MaxRequestBodySize = maxBytes;

        var originalBody = http.Request.Body;
        var alreadyRead = http.Features.Get<IFormFeature>()?.Form is not null;
        try
        {
            // Wrap Request.Body so chunked/HTTP2 requests with ContentLength == null fail at maxBytes + 1.
            if (!alreadyRead)
                http.Request.Body = new LimitedReadStream(originalBody, maxBytes, lang);
            return await http.Request.ReadFormAsync(ct);
        }
        catch (BadHttpRequestException e) when (e.StatusCode == StatusCodes.Status413PayloadTooLarge)
        {
            throw new DashboardBadRequestException(DashboardText.PayloadTooLarge(lang, maxBytes));
        }
        catch (InvalidDataException)
        {
            throw new DashboardBadRequestException(DashboardText.PayloadTooLarge(lang, maxBytes));
        }
        finally
        {
            if (!alreadyRead)
                http.Request.Body = originalBody;
        }
    }

    private sealed class LimitedReadStream(Stream inner, int maxBytes, DashboardLanguage lang) : Stream
    {
        private long _read;

        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => _read; set => throw new NotSupportedException(); }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var n = inner.Read(buffer, offset, count);
            Account(n);
            return n;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var n = await inner.ReadAsync(buffer, cancellationToken);
            Account(n);
            return n;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        private void Account(int bytesRead)
        {
            if (bytesRead <= 0)
                return;
            _read += bytesRead;
            if (_read > maxBytes)
                throw new DashboardBadRequestException(DashboardText.PayloadTooLarge(lang, maxBytes));
        }

        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private static EnqueueOptions ReadOptions(IFormCollection form, List<FieldError> errors, DashboardLanguage lang)
    {
        string? Text(string key) => form[key].ToString() is { Length: > 0 } s ? s : null;

        T? Number<T>(string key, T min, string message) where T : struct, INumber<T>
        {
            if (Text(key) is not { } s)
                return null;
            if (T.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) && value >= min)
                return value;
            errors.Add(new(key, message));
            return null;
        }

        var priority = Number("priority", short.MinValue, DashboardText.OptPriorityRange(lang));
        var delay = Number("delay", 0, DashboardText.OptDelayRange(lang));
        var maxAttempts = Number("maxAttempts", 1, DashboardText.OptMaxAttemptsRange(lang));
        DateTimeOffset? runAt = null;
        if (Text("runAt") is { } r)
        {
            if (DateTimeOffset.TryParse(r, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var at))
                runAt = at;
            else
                errors.Add(new("runAt", DashboardText.OptRunAtFormat(lang)));
        }
        if (delay is not null && runAt is not null)
        {
            errors.Add(new("runAt", DashboardText.OptDelayAndRunAtExclusive(lang)));
        }
        var uniqueConflict = UniqueConflictPolicy.Skip;
        if (Text("uniqueConflict") is { } conflictRaw)
        {
            if (DashboardRoutes.ParseEnum<UniqueConflictPolicy>(conflictRaw) is { } parsedConflict)
            {
                uniqueConflict = parsedConflict;
            }
            else
            {
                errors.Add(new("uniqueConflict", DashboardText.OptUniqueConflictInvalid(lang)));
            }
        }
        var uniqueCooldown = Number("uniqueCooldown", 0, DashboardText.OptUniqueCooldownRange(lang));
        var headers = ParseHeaders(Text("headers"), errors, lang);
        return new EnqueueOptions
        {
            Queue = Text("queue"),
            Priority = priority,
            Delay = delay is { } seconds ? TimeSpan.FromSeconds(seconds) : null,
            RunAt = runAt,
            UniqueKey = Text("uniqueKey"),
            UniqueConflict = uniqueConflict,
            UniqueCooldown = uniqueCooldown is { } cooldownSeconds ? TimeSpan.FromSeconds(cooldownSeconds) : null,
            Headers = headers,
            MaxAttempts = maxAttempts,
        };
    }

    private static Dictionary<string, string>? ParseHeaders(string? raw, List<FieldError> errors, DashboardLanguage lang)
    {
        if (raw is null)
        {
            return null;
        }
        try
        {
            using var doc = JsonDocument.Parse(raw);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                errors.Add(new("headers", DashboardText.OptHeadersInvalid(lang)));
                return null;
            }
            var result = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var prop in doc.RootElement.EnumerateObject())
            {
                if (prop.Value.ValueKind != JsonValueKind.String)
                {
                    errors.Add(new("headers", DashboardText.OptHeadersInvalid(lang)));
                    return null;
                }
                result[prop.Name] = prop.Value.GetString()!;
            }
            return result.Count == 0 ? null : result;
        }
        catch (JsonException)
        {
            errors.Add(new("headers", DashboardText.OptHeadersInvalid(lang)));
            return null;
        }
    }

    private static Task<IResult> RenderAsync(HttpContext http, EnqueuePart part, JobTypeRow type, IReadOnlyList<FormField>? fields, string? json,
        IFormCollection? values = null, IReadOnlyList<FieldError>? errors = null, string? message = null, Guid? jobId = null, int status = 200)
    {
        var context = DashboardContext.Of(http);
        return DashboardView.PageAsync<EnqueuePage>(http, DashboardText.TitleEnqueue(context.Language, type.Name), new Dictionary<string, object?>
        {
            [nameof(EnqueuePage.Type)] = type,
            [nameof(EnqueuePage.Fields)] = fields,
            [nameof(EnqueuePage.Json)] = json,
            [nameof(EnqueuePage.Values)] = values,
            [nameof(EnqueuePage.Errors)] = errors ?? [],
            [nameof(EnqueuePage.Message)] = message,
            [nameof(EnqueuePage.JobId)] = jobId,
            [nameof(EnqueuePage.Part)] = part,
            [nameof(EnqueuePage.Context)] = context,
        }, status, partial: part != EnqueuePart.Page);
    }
}
