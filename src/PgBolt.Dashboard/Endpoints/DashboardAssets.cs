using System.Diagnostics.CodeAnalysis;
using System.IO.Compression;
using System.Security.Cryptography;
using Microsoft.AspNetCore.Http;

namespace PgBolt.Dashboard.Endpoints;

internal enum AssetEncoding : byte { None, Brotli, Gzip }

internal sealed record DashboardAsset(string Hash, string ContentType, byte[] Content, byte[] Brotli, byte[] Gzip);

/// <summary>Embedded Assets/ resources addressed by content hash.</summary>
// htmx.min.js — htmx 2.0.4, sha256 e209dda5c8235479f3166defc7750e1dbcd5a5c1808b7792fc2e6733768fb447
internal sealed class DashboardAssets
{
    private const string Prefix = "PgBolt.Dashboard.Assets.";

    private readonly Dictionary<string, DashboardAsset> _byFile;
    private readonly Dictionary<string, string> _urlsByFile;

    private DashboardAssets(Dictionary<string, DashboardAsset> byFile, Dictionary<string, string> urlsByFile)
    {
        _byFile = byFile;
        _urlsByFile = urlsByFile;
        CssUrl = urlsByFile["pgbolt.css"];
        HtmxUrl = urlsByFile["htmx.min.js"];
        ScriptUrl = urlsByFile["pgbolt.js"];
    }

    public string CssUrl { get; }
    public string HtmxUrl { get; }
    public string ScriptUrl { get; }

    public static DashboardAssets Load()
    {
        var assembly = typeof(DashboardAssets).Assembly;
        var byFile = new Dictionary<string, DashboardAsset>(StringComparer.Ordinal);
        var urlsByFile = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var name in assembly.GetManifestResourceNames().Where(n => n.StartsWith(Prefix, StringComparison.Ordinal)))
        {
            using var stream = assembly.GetManifestResourceStream(name)!;
            var content = new byte[stream.Length];
            stream.ReadExactly(content);
            var file = name[Prefix.Length..];
            var hash = Convert.ToHexStringLower(SHA256.HashData(content))[..16];
            byFile[file] = new DashboardAsset(hash, ContentType(file), content, CompressBrotli(content), CompressGzip(content));
            urlsByFile[file] = $"assets/{hash}/{file}";
        }
        return new DashboardAssets(byFile, urlsByFile);
    }

    public string RelativeUrl(string file) => _urlsByFile[file];

    public bool TryGet(string hash, string file, [MaybeNullWhen(false)] out DashboardAsset asset) =>
        _byFile.TryGetValue(file, out asset) && asset.Hash == hash;

    public static IResult Serve(HttpContext http, DashboardAsset asset, bool privateCache = false)
    {
        var cacheScope = privateCache ? "private" : "public";
        var etag = $"\"{asset.Hash}\"";
        http.Response.Headers.CacheControl = $"{cacheScope}, max-age=31536000, immutable";
        http.Response.Headers.XContentTypeOptions = "nosniff";
        http.Response.Headers.ETag = etag;
        http.Response.Headers.Vary = "Accept-Encoding";
        if (MatchesIfNoneMatch(http.Request.Headers.IfNoneMatch, etag))
            return Results.StatusCode(StatusCodes.Status304NotModified);
        var encoding = NegotiateEncoding(http.Request.Headers.AcceptEncoding);
        if (encoding == AssetEncoding.Brotli && asset.Brotli.Length < asset.Content.Length)
        {
            http.Response.Headers.ContentEncoding = "br";
            return Results.Bytes(asset.Brotli, asset.ContentType);
        }
        if (encoding == AssetEncoding.Gzip && asset.Gzip.Length < asset.Content.Length)
        {
            http.Response.Headers.ContentEncoding = "gzip";
            return Results.Bytes(asset.Gzip, asset.ContentType);
        }
        return Results.Bytes(asset.Content, asset.ContentType);
    }

    internal static bool MatchesIfNoneMatch(Microsoft.Extensions.Primitives.StringValues header, string etag)
    {
        if (header.Count == 0)
            return false;
        var target = etag.AsSpan();
        for (var i = 0; i < header.Count; i++)
        {
            var remaining = (header[i] ?? "").AsSpan();
            while (remaining.Length > 0)
            {
                var comma = remaining.IndexOf(',');
                var candidate = (comma >= 0 ? remaining[..comma] : remaining).Trim();
                remaining = comma >= 0 ? remaining[(comma + 1)..] : [];
                if (candidate.Equals("*", StringComparison.Ordinal))
                    return true;
                if (candidate.StartsWith("W/", StringComparison.Ordinal))
                    candidate = candidate[2..];
                if (candidate.Equals(target, StringComparison.Ordinal))
                    return true;
            }
        }
        return false;
    }

    /// <summary>Parses Accept-Encoding for br and gzip/x-gzip tokens, respecting q-values and repeated tokens.</summary>
    internal static AssetEncoding NegotiateEncoding(Microsoft.Extensions.Primitives.StringValues header)
    {
        if (header.Count == 0)
            return AssetEncoding.None;

        var brQ = -1.0;
        var gzipQ = -1.0;
        for (var i = 0; i < header.Count; i++)
        {
            var remaining = (header[i] ?? "").AsSpan();
            while (remaining.Length > 0)
            {
                var comma = remaining.IndexOf(',');
                var item = comma >= 0 ? remaining[..comma] : remaining;
                remaining = comma >= 0 ? remaining[(comma + 1)..] : [];

                var semi = item.IndexOf(';');
                var token = (semi >= 0 ? item[..semi] : item).Trim();
                var parameters = semi >= 0 ? item[(semi + 1)..] : [];
                if (!TryParseQuality(parameters, out var q))
                    continue;

                if (token.Equals("br", StringComparison.OrdinalIgnoreCase))
                    brQ = q;
                else if (token.Equals("gzip", StringComparison.OrdinalIgnoreCase)
                         || token.Equals("x-gzip", StringComparison.OrdinalIgnoreCase))
                    gzipQ = q;
            }
        }
        if (brQ > 0 && brQ >= gzipQ)
            return AssetEncoding.Brotli;
        if (gzipQ > 0)
            return AssetEncoding.Gzip;
        return AssetEncoding.None;
    }

    private static bool TryParseQuality(ReadOnlySpan<char> parameters, out double quality)
    {
        quality = 1.0;
        while (parameters.Length > 0)
        {
            var semi = parameters.IndexOf(';');
            var part = (semi >= 0 ? parameters[..semi] : parameters).Trim();
            parameters = semi >= 0 ? parameters[(semi + 1)..] : [];

            var eq = part.IndexOf('=');
            if (eq < 0)
                continue;
            var name = part[..eq].Trim();
            var value = part[(eq + 1)..].Trim();
            if (!name.Equals("q", StringComparison.OrdinalIgnoreCase))
                continue;
            if (!double.TryParse(value, System.Globalization.NumberStyles.AllowDecimalPoint, System.Globalization.CultureInfo.InvariantCulture, out var q)
                || double.IsNaN(q) || q < 0 || q > 1)
                return false;
            quality = q;
        }
        return true;
    }

    private static byte[] CompressBrotli(byte[] content)
    {
        using var output = new MemoryStream();
        using (var compressor = new BrotliStream(output, CompressionLevel.SmallestSize, leaveOpen: true))
            compressor.Write(content);
        return output.ToArray();
    }

    private static byte[] CompressGzip(byte[] content)
    {
        using var output = new MemoryStream();
        using (var compressor = new GZipStream(output, CompressionLevel.SmallestSize, leaveOpen: true))
            compressor.Write(content);
        return output.ToArray();
    }

    private static string ContentType(string file) => Path.GetExtension(file) switch
    {
        ".js" => "text/javascript; charset=utf-8",
        ".css" => "text/css; charset=utf-8",
        _ => throw new InvalidOperationException($"PgBolt dashboard: unexpected asset '{file}'."),
    };
}
