namespace PgBolt.Cli.Tests;

public sealed class CliUnitTests
{
    private static readonly Func<string, string?> NoEnv = _ => null;

    [Theory]
    [InlineData("--help")]
    [InlineData("-h")]
    public async Task Help_ReturnsZeroAndWritesUsage(string flag)
    {
        var (code, stdout, stderr) = await InvokeAsync([flag]);

        Assert.Equal(CliApp.ExitSuccess, code);
        Assert.Contains("PgBolt CLI (pgbolt)", stdout, StringComparison.Ordinal);
        Assert.Contains("PGBOLT_CONNECTION", stdout, StringComparison.Ordinal);
        Assert.Equal(string.Empty, stderr);
    }

    [Fact]
    public async Task NoArgs_ReturnsUsageError()
    {
        var (code, _, stderr) = await InvokeAsync([]);

        Assert.Equal(CliApp.ExitUsage, code);
        Assert.Contains("No command specified", stderr, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("bogus")]
    [InlineData("dlq")]
    [InlineData("dlq", "unknown")]
    [InlineData("queue")]
    [InlineData("queue", "unknown")]
    [InlineData("queue", "pause")]
    [InlineData("queue", "limit", "default")]
    [InlineData("queue", "rate-limit", "default")]
    [InlineData("recurring")]
    [InlineData("recurring", "trigger")]
    [InlineData("audit")]
    [InlineData("audit", "purge")]
    public async Task UnknownOrIncompleteCommand_ReturnsUsageError(params string[] args)
    {
        var (code, _, stderr) = await InvokeAsync(args);

        Assert.Equal(CliApp.ExitUsage, code);
        Assert.StartsWith("Error:", stderr, StringComparison.Ordinal);
    }

    [Fact]
    public async Task MissingConnection_ReturnsUsageError()
    {
        var (code, _, stderr) = await InvokeAsync(["status"]);

        Assert.Equal(CliApp.ExitUsage, code);
        Assert.Contains("PGBOLT_CONNECTION", stderr, StringComparison.Ordinal);
    }

    [Fact]
    public void Parse_UsesConnectionEnvFallback()
    {
        var result = CliArgs.Parse(["migrate", "--schema", "custom_s"], name =>
            name == CliArgs.ConnectionEnvVar ? "Host=localhost;Database=app" : null);

        Assert.Null(result.Error);
        Assert.NotNull(result.Options);
        Assert.Equal("Host=localhost;Database=app", result.Options.ConnectionString);
        Assert.Equal("custom_s", result.Options.Schema);
    }

    [Fact]
    public void Parse_ConnectionFlagOverridesEnv()
    {
        var result = CliArgs.Parse(["status", "-c", "Host=flag"], name =>
            name == CliArgs.ConnectionEnvVar ? "Host=env" : null);

        Assert.Null(result.Error);
        Assert.Equal("Host=flag", result.Options!.ConnectionString);
    }

    [Fact]
    public async Task Script_RequiresNoConnection_AndFiltersByVersion()
    {
        var (code, stdout, stderr) = await InvokeAsync(["script", "--schema", "custom_schema", "--from", "3"]);

        Assert.Equal(CliApp.ExitSuccess, code);
        Assert.Equal(string.Empty, stderr);
        Assert.Contains("custom_schema.schema_version", stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("-- V001", stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("-- V002", stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("-- V003", stdout, StringComparison.Ordinal);
        Assert.Contains("-- V004", stdout, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("migrate", "--connection", "Host=x", "--schema", "Bad-Name")]
    [InlineData("migrate", "--connection", "Host=x", "--lock-timeout", "0")]
    [InlineData("migrate", "--connection", "Host=x", "--lock-timeout", "-1")]
    [InlineData("migrate", "--connection", "Host=x", "--lock-timeout", "abc")]
    [InlineData("migrate", "--connection", "Host=x", "--lock-timeout", "NaN")]
    [InlineData("script", "--from", "-1")]
    [InlineData("script", "--from", "abc")]
    [InlineData("script", "--connection", "Host=x")]
    [InlineData("status", "--connection", "Host=x", "--limit", "10")]
    [InlineData("dlq", "list", "--connection", "Host=x", "--limit", "0")]
    [InlineData("dlq", "list", "--connection", "Host=x", "--limit", "1001")]
    [InlineData("dlq", "list", "--connection", "Host=x", "--limit", "abc")]
    [InlineData("dlq", "purge", "--connection", "Host=x", "--limit", "10001")]
    [InlineData("audit", "list", "--connection", "Host=x", "--limit", "0")]
    [InlineData("queue", "limit", "default", "-1", "--connection", "Host=x")]
    [InlineData("queue", "limit", "default", "abc", "--connection", "Host=x")]
    [InlineData("queue", "rate-limit", "default", "0", "--connection", "Host=x")]
    [InlineData("queue", "rate-limit", "default", "-5", "--connection", "Host=x")]
    [InlineData("queue", "rate-limit", "default", "Infinity", "--connection", "Host=x")]
    [InlineData("queue", "rate-limit", "default", "abc", "--connection", "Host=x")]
    [InlineData("status", "--connection", "Host=x", "--unknown-flag", "1")]
    [InlineData("status", "--connection")]
    [InlineData("status", "--connection", "Host=x", "--schema", "a", "--schema", "b")]
    public async Task InvalidFlagsOrValues_ReturnUsageError(params string[] args)
    {
        var (code, _, stderr) = await InvokeAsync(args);

        Assert.Equal(CliApp.ExitUsage, code);
        Assert.StartsWith("Error:", stderr, StringComparison.Ordinal);
    }

    [Fact]
    public void Parse_QueueLimitAndRateLimitAndActorOptions()
    {
        var limitInt = CliArgs.Parse(["queue", "limit", "emails", "12", "-c", "Host=x"], NoEnv);
        Assert.Equal(QueueLimitMode.Set, limitInt.Options!.LimitMode);
        Assert.Equal(12, limitInt.Options.MaxConcurrency);

        var limitUnlimited = CliArgs.Parse(["queue", "limit", "emails", "unlimited", "-c", "Host=x"], NoEnv);
        Assert.Equal(QueueLimitMode.Unlimited, limitUnlimited.Options!.LimitMode);
        Assert.Null(limitUnlimited.Options.MaxConcurrency);

        var limitReset = CliArgs.Parse(["queue", "limit", "emails", "reset", "-c", "Host=x"], NoEnv);
        Assert.Equal(QueueLimitMode.Reset, limitReset.Options!.LimitMode);

        var rateSet = CliArgs.Parse(["queue", "rate-limit", "emails", "2.5", "-c", "Host=x"], NoEnv);
        Assert.Equal(2.5, rateSet.Options!.RateLimit);
        Assert.False(rateSet.Options.ClearRateLimit);

        var rateClear = CliArgs.Parse(["queue", "rate-limit", "emails", "clear", "-c", "Host=x"], NoEnv);
        Assert.True(rateClear.Options!.ClearRateLimit);

        var pause = CliArgs.Parse(["recurring", "pause", "nightly", "--by", "ops", "-c", "Host=x"], NoEnv);
        Assert.Equal("nightly", pause.Options!.TargetId);
        Assert.Equal("ops", pause.Options.Actor);
    }

    [Fact]
    public void Short_connection_equals_flag_parses_without_leaking_credentials()
    {
        var parsed = CliArgs.Parse(["status", "-c=Host=localhost;Password=SuperSecret123"], NoEnv);
        Assert.Null(parsed.Error);
        Assert.Equal("Host=localhost;Password=SuperSecret123", parsed.Options!.ConnectionString);
    }

    [Fact]
    public async Task Large_lock_timeout_returns_usage_exit_code_without_overflow()
    {
        var (code, _, stderr) = await InvokeAsync(["migrate", "-c", "Host=localhost", "--lock-timeout", "1e30"]);
        Assert.Equal(CliApp.ExitUsage, code);
        Assert.Contains("Invalid --lock-timeout", stderr);
    }

    [Fact]
    public void CliDb_rejects_invalid_schema_name_in_constructor()
    {
        using var ds = CliDb.CreateDataSource("Host=localhost;Database=postgres");
        Assert.Throws<ArgumentException>(() => new CliDb(ds, "bad;DROP TABLE x;"));
    }

    private static async Task<(int Code, string Stdout, string Stderr)> InvokeAsync(
        string[] args,
        Func<string, string?>? getEnv = null)
    {
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var code = await CliApp.RunAsync(args, stdout, stderr, getEnv ?? NoEnv, TestContext.Current.CancellationToken);
        return (code, stdout.ToString(), stderr.ToString());
    }
}
