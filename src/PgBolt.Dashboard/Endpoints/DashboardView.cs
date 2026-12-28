using System.Buffers;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Unicode;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Dashboard.Components;
using PgBolt.Dashboard.Components.Parts;

namespace PgBolt.Dashboard.Endpoints;

internal static class DashboardView
{
    private static readonly UTF8Encoding Utf8NoBom = new(encoderShouldEmitUTF8Identifier: false);

    /// <summary>Returns true for htmx requests except history restore requests (which require the full shell).</summary>
    public static bool WantsFragment(HttpRequest request) =>
        request.Headers["HX-Request"] == "true" && request.Headers["HX-History-Restore-Request"] != "true";

    /// <summary>Returns true when the htmx swap target is #main (navigation fragments include &lt;title&gt;).</summary>
    public static bool TargetsMain(HttpRequest request) => request.Headers["HX-Target"] == "main";

    /// <summary>Renders a fragment (<paramref name="partial"/> omits &lt;title&gt;) for htmx or a full page inside <see cref="Shell"/>.</summary>
    public static async Task<IResult> PageAsync<TPage>(HttpContext http, string title, IReadOnlyDictionary<string, object?> parameters,
        int status = 200, bool partial = false) where TPage : IComponent
    {
        Type component;
        IReadOnlyDictionary<string, object?> componentParameters;
        string? fragmentTitle;
        if (WantsFragment(http.Request))
        {
            component = typeof(TPage);
            componentParameters = parameters;
            fragmentTitle = partial ? null : title;
        }
        else
        {
            component = typeof(Shell);
            componentParameters = new Dictionary<string, object?>
            {
                [nameof(Shell.Title)] = title,
                [nameof(Shell.Context)] = DashboardContext.Of(http),
                [nameof(Shell.Body)] = typeof(TPage),
                [nameof(Shell.BodyParameters)] = parameters,
            };
            fragmentTitle = null;
        }

        // Render inside PageAsync so render errors still flow through DashboardErrorFilter, while writing straight to pooled UTF-8 bytes.
        using var writer = new PooledUtf8TextWriter();
        await using var renderer = new HtmlRenderer(new RenderServices(http.RequestServices),
            http.RequestServices.GetRequiredService<ILoggerFactory>());
        var view = ParameterView.FromDictionary(
            componentParameters as IDictionary<string, object?> ?? new Dictionary<string, object?>(componentParameters));
        if (fragmentTitle is not null)
        {
            writer.Write("<title>");
            RenderServices.Encoder.Encode(writer, fragmentTitle);
            writer.Write(" · PgBolt</title>");
        }
        await renderer.Dispatcher.InvokeAsync(async () =>
        {
            var root = await renderer.RenderComponentAsync(component, view);
            root.WriteHtmlTo(writer);
        });
        var buffer = writer.Detach(out var length);
        return new PooledBytesResult(buffer, length, status);
    }

    /// <summary>Renders an error page or fragment; includes &lt;title&gt; only when targeting #main.</summary>
    public static Task<IResult> ErrorAsync(HttpContext http, int status, string message)
    {
        var context = DashboardContext.Of(http);
        return PageAsync<ErrorView>(http, Views.DashboardText.TitleError(context.Language), new Dictionary<string, object?>
        {
            [nameof(ErrorView.Status)] = status,
            [nameof(ErrorView.Message)] = message,
            [nameof(ErrorView.Context)] = context,
        }, status, partial: !TargetsMain(http.Request));
    }

    public static async Task<string> RenderAsync(HttpContext http, Type component, IReadOnlyDictionary<string, object?> parameters)
    {
        await using var renderer = new HtmlRenderer(new RenderServices(http.RequestServices),
            http.RequestServices.GetRequiredService<ILoggerFactory>());
        var view = ParameterView.FromDictionary(parameters as IDictionary<string, object?> ?? new Dictionary<string, object?>(parameters));
        return await renderer.Dispatcher.InvokeAsync(async () => (await renderer.RenderComponentAsync(component, view)).ToHtmlString());
    }

    /// <summary>Applies dashboard HTTP security headers (CSP, frame, nosniff, referrer policy).</summary>
    internal static void ApplySecurityHeaders(HttpContext http)
    {
        var options = http.RequestServices?.GetService<PgBoltDashboardOptions>();
        var headers = http.Response.Headers;
        headers.XFrameOptions = "DENY";
        headers.XContentTypeOptions = "nosniff";
        headers["Referrer-Policy"] = "no-referrer";
        var csp = options is null ? PgBoltDashboardOptions.DefaultContentSecurityPolicy : options.ContentSecurityPolicy;
        if (!string.IsNullOrEmpty(csp))
            headers.ContentSecurityPolicy = csp;
    }

    private sealed class PooledBytesResult(byte[] buffer, int length, int status) : IResult
    {
        public async Task ExecuteAsync(HttpContext http)
        {
            try
            {
                http.Response.StatusCode = status;
                http.Response.ContentType = "text/html; charset=utf-8";
                http.Response.ContentLength = length;
                http.Response.Headers.Vary = "HX-Request, HX-History-Restore-Request";
                http.Response.Headers.CacheControl = "no-store";
                ApplySecurityHeaders(http);
                await http.Response.Body.WriteAsync(buffer.AsMemory(0, length), http.RequestAborted);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }
    }

    internal sealed class PooledUtf8TextWriter : TextWriter
    {
        private readonly System.Text.Encoder _encoder = Utf8NoBom.GetEncoder();
        private byte[] _buffer = ArrayPool<byte>.Shared.Rent(4096);
        private int _length;
        private bool _pendingSurrogate;

        public override Encoding Encoding => Utf8NoBom;

        public override void Write(char value)
        {
            // Skip the ASCII fast path when a high surrogate is buffered in _encoder so output order is preserved.
            if (!_pendingSurrogate && value < 0x80)
            {
                if (_length == _buffer.Length)
                    Grow(_buffer.Length * 2);
                _buffer[_length++] = (byte)value;
                return;
            }
            Write(new ReadOnlySpan<char>(in value));
        }

        public override void Write(string? value)
        {
            if (!string.IsNullOrEmpty(value))
                Write(value.AsSpan());
        }

        public override void Write(char[] buffer, int index, int count)
        {
            if (count > 0)
                Write(buffer.AsSpan(index, count));
        }

        public override void Write(ReadOnlySpan<char> buffer)
        {
            if (buffer.IsEmpty)
                return;
            _pendingSurrogate = char.IsHighSurrogate(buffer[^1]);
            while (!buffer.IsEmpty)
            {
                if (_buffer.Length - _length < 4)
                    Grow(Math.Max(_buffer.Length * 2, _length + 4));
                _encoder.Convert(buffer, _buffer.AsSpan(_length), flush: false, out var charsUsed, out var bytesWritten, out _);
                _length += bytesWritten;
                buffer = buffer[charsUsed..];
            }
        }

        public ReadOnlyMemory<byte> Finish()
        {
            FlushEncoder();
            return _buffer.AsMemory(0, _length);
        }

        public byte[] Detach(out int length)
        {
            FlushEncoder();
            var detached = _buffer;
            length = _length;
            _buffer = [];
            _length = 0;
            return detached;
        }

        private void FlushEncoder()
        {
            _pendingSurrogate = false;
            var completed = false;
            while (!completed)
            {
                if (_buffer.Length - _length < 4)
                    Grow(Math.Max(_buffer.Length * 2, _length + 4));
                _encoder.Convert([], _buffer.AsSpan(_length), flush: true, out _, out var bytesWritten, out completed);
                _length += bytesWritten;
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                var buffer = _buffer;
                _buffer = [];
                if (buffer.Length > 0)
                    ArrayPool<byte>.Shared.Return(buffer);
            }
            base.Dispose(disposing);
        }

        private void Grow(int minCapacity)
        {
            var next = ArrayPool<byte>.Shared.Rent(minCapacity);
            _buffer.AsSpan(0, _length).CopyTo(next);
            ArrayPool<byte>.Shared.Return(_buffer);
            _buffer = next;
        }
    }

    /// <summary>
    /// Overrides HtmlEncoder with UnicodeRanges.All for dashboard rendering only so non-Latin text is emitted unescaped.
    /// Hides host NavigationManager to prevent uninitialized form action rewriting outside Razor Components.
    /// </summary>
    private sealed class RenderServices(IServiceProvider inner) : IServiceProvider
    {
        internal static readonly HtmlEncoder Encoder = HtmlEncoder.Create(UnicodeRanges.All);

        public object? GetService(Type serviceType) =>
            serviceType == typeof(HtmlEncoder) ? Encoder
            : serviceType == typeof(NavigationManager) ? null
            : inner.GetService(serviceType);
    }
}
