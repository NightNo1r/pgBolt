using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Primitives;

namespace PgBolt.Dashboard.Endpoints;

internal static class DashboardPaths
{
    /// <summary>
    /// Computes the dashboard base path without a trailing slash: optional trusted <c>X-Forwarded-Prefix</c> +
    /// <c>PathBase</c> + the first N segments of the request path, where N is the endpoint pattern segment count
    /// minus its local template segment count.
    /// </summary>
    public static string BasePath(HttpContext http)
    {
        var endpoint = (RouteEndpoint)http.GetEndpoint()!;
        var local = endpoint.Metadata.GetMetadata<DashboardEndpoint>()?.LocalSegments ?? throw new InvalidOperationException(
            $"PgBolt dashboard: endpoint '{endpoint.DisplayName}' is not a dashboard endpoint; map host endpoints outside the dashboard group.");
        var keep = endpoint.RoutePattern.PathSegments.Count - local;
        var pathBase = (http.Request.PathBase.Value ?? "").TrimEnd('/');
        var options = http.RequestServices?.GetService<PgBoltDashboardOptions>();
        if (options?.TrustForwardedPrefix == true && http.Request.Headers.TryGetValue("X-Forwarded-Prefix", out var forwarded))
        {
            var prefix = SanitizeForwardedPrefix(forwarded);
            if (prefix.Length > 0)
                pathBase = prefix + pathBase;
        }
        if (keep == 0)
            return pathBase;
        return BuildBasePath(pathBase, (http.Request.Path.Value ?? "").AsSpan(), keep);
    }

    /// <summary>
    /// Sanitizes an <c>X-Forwarded-Prefix</c> header into a leading-slash path without trailing slash.
    /// Rejects schemes, non-ASCII, control/unsafe chars, repeated slashes, and dot / percent-encoded dot segments.
    /// </summary>
    internal static string SanitizeForwardedPrefix(StringValues header)
    {
        if (header.Count == 0)
            return "";
        var raw = (header[0] ?? "").AsSpan();
        var comma = raw.IndexOf(',');
        if (comma >= 0)
            raw = raw[..comma];
        raw = raw.Trim();
        if (raw.IsEmpty)
            return "";

        // Reject schemes, repeated slashes, unsafe delimiters, control chars, whitespace, and non-ASCII bytes.
        if (raw.Contains("://", StringComparison.Ordinal) || raw.Contains("//", StringComparison.Ordinal))
            return "";
        foreach (var ch in raw)
        {
            if (ch < 0x21 || ch > 0x7E || ch is '\\' or '?' or '#' or '<' or '>' or '"' or '\'' or ';')
                return "";
        }

        var parts = new List<string>();
        var i = 0;
        while (i < raw.Length)
        {
            while (i < raw.Length && raw[i] == '/')
                i++;
            var start = i;
            while (i < raw.Length && raw[i] != '/')
                i++;
            if (i > start)
            {
                var segment = raw[start..i];
                if (IsDotSegment(segment))
                    return "";
                parts.Add(segment.ToString());
            }
        }
        return parts.Count == 0 ? "" : "/" + string.Join('/', parts);
    }

    private static bool IsDotSegment(ReadOnlySpan<char> segment)
    {
        // Reject literal "." / ".." and percent-encoded variants like "%2e", "%2E%2e", ".%2e".
        var dotCount = 0;
        var i = 0;
        while (i < segment.Length)
        {
            if (segment[i] == '.')
            {
                dotCount++;
                i++;
            }
            else if (i + 2 < segment.Length && segment[i] == '%' && segment[i + 1] == '2'
                     && (segment[i + 2] is 'e' or 'E'))
            {
                dotCount++;
                i += 3;
            }
            else
            {
                return false;
            }
        }
        return dotCount is 1 or 2;
    }

    /// <summary>
    /// Extracts the first <paramref name="keep"/> non-empty '/'-separated segments from <paramref name="path"/>
    /// prefixed with <paramref name="pathBase"/> without allocating a split array.
    /// </summary>
    internal static string BuildBasePath(string pathBase, ReadOnlySpan<char> path, int keep)
    {
        if (keep == 0)
            return pathBase;

        var index = 0;
        var found = 0;
        var totalLength = 0;
        var clean = path.Length > 0 && path[0] == '/';
        var cleanEnd = 0;

        while (index < path.Length && found < keep)
        {
            var slashStart = index;
            while (index < path.Length && path[index] == '/')
                index++;
            if (index == path.Length)
                break;

            if (index - slashStart != 1)
                clean = false;

            var segStart = index;
            while (index < path.Length && path[index] != '/')
                index++;

            totalLength += 1 + (index - segStart);
            found++;
            cleanEnd = index;
        }

        if (found < keep)
            throw new ArgumentOutOfRangeException(nameof(keep), $"Path has {found} segments, expected at least {keep}.");

        if (clean)
            return pathBase.Length == 0 ? path[..cleanEnd].ToString() : string.Concat(pathBase, path[..cleanEnd]);

        return string.Create(pathBase.Length + totalLength, (pathBase, path: path.ToString(), keep), static (dest, state) =>
        {
            state.pathBase.AsSpan().CopyTo(dest);
            var pos = state.pathBase.Length;
            var src = state.path.AsSpan();
            var i = 0;
            var count = 0;
            while (i < src.Length && count < state.keep)
            {
                while (i < src.Length && src[i] == '/')
                    i++;
                if (i == src.Length)
                    break;
                var start = i;
                while (i < src.Length && src[i] != '/')
                    i++;
                dest[pos++] = '/';
                var seg = src[start..i];
                seg.CopyTo(dest[pos..]);
                pos += seg.Length;
                count++;
            }
        });
    }
}
