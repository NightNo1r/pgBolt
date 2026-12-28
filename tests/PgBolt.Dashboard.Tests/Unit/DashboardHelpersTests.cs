using System.IO.Compression;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Primitives;
using PgBolt.Dashboard.Endpoints;

namespace PgBolt.Dashboard.Tests.Unit;

public sealed class DashboardHelpersTests
{
    [Theory]
    [InlineData("", "/pgbolt/jobs/failed", 1, "/pgbolt")]
    [InlineData("", "/pgbolt", 1, "/pgbolt")]
    [InlineData("", "/pgbolt/", 1, "/pgbolt")]
    [InlineData("/app", "/admin/pgbolt/jobs", 2, "/app/admin/pgbolt")]
    [InlineData("", "//pgbolt///jobs/failed", 1, "/pgbolt")]
    [InlineData("/app", "//admin///pgbolt//jobs", 2, "/app/admin/pgbolt")]
    [InlineData("/app", "pgbolt/jobs", 1, "/app/pgbolt")]
    [InlineData("/app", "/anything", 0, "/app")]
    public void BuildBasePath_handles_leading_repeated_and_trailing_slashes(string pathBase, string path, int keep, string expected) =>
        Assert.Equal(expected, DashboardPaths.BuildBasePath(pathBase, path, keep));

    [Fact]
    public void BuildBasePath_throws_when_path_has_fewer_segments_than_keep() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => DashboardPaths.BuildBasePath("", "/only", 2));

    [Theory]
    [InlineData(null, "")]
    [InlineData("", "")]
    [InlineData("/", "")]
    [InlineData("/proxy", "/proxy")]
    [InlineData("/proxy/", "/proxy")]
    [InlineData("proxy/sub/", "/proxy/sub")]
    [InlineData("/first, /second", "/first")]
    [InlineData("https://evil.example/x", "")]
    [InlineData("/bad\\path", "")]
    [InlineData("/bad?query=1", "")]
    [InlineData("/bad#frag", "")]
    [InlineData("/bad/../escape", "")]
    [InlineData("/bad space", "")]
    [InlineData("/прокси", "")]
    [InlineData("//evil.com", "")]
    [InlineData("/a//b", "")]
    [InlineData("/%2e%2e/admin", "")]
    [InlineData("/%2E/x", "")]
    [InlineData("/<script>", "")]
    public void SanitizeForwardedPrefix_normalizes_or_rejects(string? raw, string expected)
    {
        var values = raw is null ? StringValues.Empty : new StringValues(raw);

        Assert.Equal(expected, DashboardPaths.SanitizeForwardedPrefix(values));
    }

    [Theory]
    [InlineData(null, "\"abc\"", false)]
    [InlineData("\"abc\"", "\"abc\"", true)]
    [InlineData("W/\"abc\"", "\"abc\"", true)]
    [InlineData("\"other\", \"abc\"", "\"abc\"", true)]
    [InlineData("*", "\"abc\"", true)]
    [InlineData("\"other\"", "\"abc\"", false)]
    public void MatchesIfNoneMatch_handles_weak_multiple_and_wildcard(string? header, string etag, bool expected)
    {
        var values = header is null ? StringValues.Empty : new StringValues(header);

        Assert.Equal(expected, DashboardAssets.MatchesIfNoneMatch(values, etag));
    }

    [Theory]
    [InlineData("ok")]
    [InlineData("запущена")]
    [InlineData("a \"b\" \\ c <d> & e")]
    public void Notify_header_produces_valid_ascii_json(string message)
    {
        var header = DashboardNotify.Header(message);

        Assert.All(header, ch => Assert.True(ch < 128));
        using var doc = JsonDocument.Parse(header);
        Assert.Equal(message, doc.RootElement.GetProperty("pgbolt:notify").GetString());
    }

    [Theory]
    [InlineData('a', 600)]
    [InlineData('я', 100)]
    public void Notify_header_encodes_long_message_via_fallback(char ch, int count)
    {
        var message = new string(ch, count);
        var header = DashboardNotify.Header(message);

        Assert.All(header, c => Assert.True(c < 128));
        using var doc = JsonDocument.Parse(header);
        Assert.Equal(message, doc.RootElement.GetProperty("pgbolt:notify").GetString());
    }

    [Theory]
    [InlineData(null, nameof(AssetEncoding.None))]
    [InlineData("", nameof(AssetEncoding.None))]
    [InlineData("gzip, br", nameof(AssetEncoding.Brotli))]
    [InlineData("BR;q=0.8, deflate", nameof(AssetEncoding.Brotli))]
    [InlineData("br;q=0, gzip;q=1", nameof(AssetEncoding.Gzip))]
    [InlineData("br;q=0.1, gzip;q=1.0", nameof(AssetEncoding.Gzip))]
    [InlineData("br, br;q=0", nameof(AssetEncoding.None))]
    [InlineData("x-gzip", nameof(AssetEncoding.Gzip))]
    [InlineData("gzip;q=0, x-gzip;q=0.8", nameof(AssetEncoding.Gzip))]
    [InlineData("brx, gzipx", nameof(AssetEncoding.None))]
    [InlineData("gzip;q=0.0, br;q=0.000", nameof(AssetEncoding.None))]
    public void NegotiateEncoding_parses_tokens_and_quality(string? header, string expected)
    {
        var values = header is null ? StringValues.Empty : new StringValues(header);

        Assert.Equal(Enum.Parse<AssetEncoding>(expected), DashboardAssets.NegotiateEncoding(values));
    }

    [Fact]
    public void PooledUtf8TextWriter_preserves_surrogate_ordering()
    {
        using (var lone = new DashboardView.PooledUtf8TextWriter())
        {
            lone.Write('\uD83D');
            lone.Write('a');
            lone.Write('\uDE00');
            Assert.Equal("\uFFFDa\uFFFD", System.Text.Encoding.UTF8.GetString(lone.Finish().Span));
        }

        using (var pair = new DashboardView.PooledUtf8TextWriter())
        {
            pair.Write('\uD83D');
            pair.Write('\uDE00');
            Assert.Equal("\U0001F600", System.Text.Encoding.UTF8.GetString(pair.Finish().Span));
        }

        using (var trailing = new DashboardView.PooledUtf8TextWriter())
        {
            trailing.Write("x");
            trailing.Write('\uD83D');
            Assert.Equal("x\uFFFD", System.Text.Encoding.UTF8.GetString(trailing.Finish().Span));
        }
    }

    [Fact]
    public async Task Assets_serve_brotli_gzip_or_identity_with_vary()
    {
        var assets = DashboardAssets.Load();
        var hash = assets.HtmxUrl.Split('/')[1];
        Assert.True(assets.TryGet(hash, "htmx.min.js", out var asset));
        Assert.True(asset.Brotli.Length < asset.Content.Length);
        Assert.True(asset.Gzip.Length < asset.Content.Length);

        var (brEncoding, brVary, brBody) = await InvokeServeAsync(asset, "gzip, br");
        Assert.Equal("br", brEncoding);
        Assert.Equal("Accept-Encoding", brVary);
        Assert.Equal(asset.Content, DecompressBrotli(brBody));

        var (gzEncoding, gzVary, gzBody) = await InvokeServeAsync(asset, "br;q=0, gzip");
        Assert.Equal("gzip", gzEncoding);
        Assert.Equal("Accept-Encoding", gzVary);
        Assert.Equal(asset.Content, DecompressGzip(gzBody));

        var (idEncoding, idVary, idBody) = await InvokeServeAsync(asset, null);
        Assert.Null(idEncoding);
        Assert.Equal("Accept-Encoding", idVary);
        Assert.Equal(asset.Content, idBody);
    }

    private static async Task<(string? Encoding, string? Vary, byte[] Body)> InvokeServeAsync(DashboardAsset asset, string? acceptEncoding)
    {
        await using var services = new ServiceCollection().AddLogging().BuildServiceProvider();
        var http = new DefaultHttpContext { RequestServices = services };
        using var body = new MemoryStream();
        http.Response.Body = body;
        if (acceptEncoding is not null)
            http.Request.Headers.AcceptEncoding = acceptEncoding;

        await DashboardAssets.Serve(http, asset).ExecuteAsync(http);

        return (
            http.Response.Headers.ContentEncoding.Count > 0 ? http.Response.Headers.ContentEncoding.ToString() : null,
            http.Response.Headers.Vary.Count > 0 ? http.Response.Headers.Vary.ToString() : null,
            body.ToArray());
    }

    private static byte[] DecompressBrotli(byte[] data)
    {
        using var input = new MemoryStream(data);
        using var brotli = new BrotliStream(input, CompressionMode.Decompress);
        using var output = new MemoryStream();
        brotli.CopyTo(output);
        return output.ToArray();
    }

    private static byte[] DecompressGzip(byte[] data)
    {
        using var input = new MemoryStream(data);
        using var gzip = new GZipStream(input, CompressionMode.Decompress);
        using var output = new MemoryStream();
        gzip.CopyTo(output);
        return output.ToArray();
    }
}
