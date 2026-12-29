using System.Text;
using Microsoft.Extensions.Logging.Abstractions;

namespace PgBolt.Abstractions.Tests;

public sealed class ContractsTests
{
    [Fact]
    public void JobId_New_is_uuid_v7()
    {
        var id = JobId.New();
        Assert.Equal(7, id.Value.Version);
        Assert.Equal(id.Value.ToString(), id.ToString());
    }

    [Fact]
    public void JobAttribute_has_spec_defaults()
    {
        var a = new JobAttribute("orders.send-receipt");
        Assert.Equal("orders.send-receipt", a.Name);
        Assert.Equal("default", a.Queue);
        Assert.Equal(10, a.MaxAttempts);
        Assert.Equal(0, a.Priority);
        Assert.Null(a.RetryDelaysSeconds);
    }

    [Fact]
    public void JobEventKind_codes_match_spec()
    {
        Assert.Equal(1, (short)JobEventKind.Retry);
        Assert.Equal(2, (short)JobEventKind.Failed);
        Assert.Equal(3, (short)JobEventKind.LeaseExpired);
        Assert.Equal(4, (short)JobEventKind.Cancelled);
        Assert.Equal(5, (short)JobEventKind.Requeued);
        Assert.Equal(6, (short)JobEventKind.Triggered);
        Assert.Equal(7, (short)JobEventKind.NoExecutor);
    }

    [Fact]
    public void JobDescriptor_SameAs_compares_retry_delays_by_value()
    {
        var a = new JobDescriptor("x", "q", 3, 1, [1, 2]);
        var b = new JobDescriptor("x", "q", 3, 1, [1, 2]);
        var c = new JobDescriptor("x", "q", 3, 1, null);
        var d = new JobDescriptor("x", "q", 3, 1, []);
        var e = new JobDescriptor("x", "q", 3, 1, [1, 3]);
        Assert.True(a.SameAs(b));
        Assert.False(a.SameAs(c));
        Assert.Equal(a, b);
        Assert.True(a == b);
        Assert.False(a != b);
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.NotEqual(c, d);
        Assert.NotEqual(a, e);
        Assert.NotEqual(a, c);
        Assert.False(a.Equals(null));
        Assert.False(a.SameAs(null!));
        Assert.True(a.Equals(a));
    }

    [Fact]
    public void JobContext_exposes_constructor_values()
    {
        var id = JobId.New();
        var parent = JobId.New();
        var batch = BatchId.New();
        var ctx = new JobContext(id, "n", 2, 5, parent, batch, NullLogger.Instance);
        Assert.Equal((id, "n", 2, 5, parent, batch), (ctx.JobId, ctx.JobName, ctx.Attempt, ctx.MaxAttempts, ctx.ParentId, ctx.BatchId));
        Assert.Same(NullLogger.Instance, ctx.Logger);
    }

    [Fact]
    public void JobContext_handles_all_null_and_populated_optional_fields()
    {
        var id = JobId.New();
        var empty = new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance);
        Assert.Null(empty.ParentId);
        Assert.Null(empty.BatchId);
        Assert.Null(empty.ParentBatchId);
        Assert.Null(empty.ScheduledAt);
        Assert.Null(empty.RecurringJobId);

        var parent = JobId.New();
        var batch = BatchId.New();
        var parentBatch = BatchId.New();
        var scheduledAt = new DateTimeOffset(2026, 12, 27, 20, 0, 0, TimeSpan.Zero);
        var full = new JobContext(id, "n", 2, 5, parent, batch, NullLogger.Instance, scheduledAt, "rec-1", parentBatch);
        Assert.Equal(parent, full.ParentId);
        Assert.Equal(batch, full.BatchId);
        Assert.Equal(parentBatch, full.ParentBatchId);
        Assert.Equal(scheduledAt, full.ScheduledAt);
        Assert.Equal("rec-1", full.RecurringJobId);

        // Single optional field set at a time must preserve it while leaving others null.
        Assert.Equal(parent, new JobContext(id, "n", 1, 3, parent, null, NullLogger.Instance).ParentId);
        Assert.Equal(batch, new JobContext(id, "n", 1, 3, null, batch, NullLogger.Instance).BatchId);
        Assert.Equal(scheduledAt, new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, scheduledAt: scheduledAt).ScheduledAt);
        Assert.Equal("r", new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, recurringJobId: "r").RecurringJobId);
        Assert.Equal(parentBatch, new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, parentBatchId: parentBatch).ParentBatchId);
        Assert.Equal("emails", new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, queue: "emails").Queue);
    }

    [Fact]
    public void JobContext_with_only_queue_does_not_allocate_optional_metadata()
    {
        var ctx = new JobContext(JobId.New(), "n", 1, 3, null, null, NullLogger.Instance, queue: "emails");
        var optionalField = typeof(JobContext).GetField("_optional",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);

        Assert.Equal("emails", ctx.Queue);
        Assert.Null(ctx.ParentId);
        Assert.Null(ctx.BatchId);
        Assert.Null(ctx.ParentBatchId);
        Assert.Null(ctx.ScheduledAt);
        Assert.Null(ctx.RecurringJobId);
        Assert.Null(ctx.Headers);
        Assert.NotNull(optionalField);
        Assert.Null(optionalField.GetValue(ctx));
    }

    [Fact]
    public void JobId_supports_span_utf8_formatting_parsing_and_comparison()
    {
        var smaller = new JobId(new Guid("00000000-0000-0000-0000-000000000001"));
        var larger = new JobId(new Guid("00000000-0000-0000-0000-000000000002"));

        Assert.True(smaller.CompareTo(larger) < 0);
        Assert.True(larger.CompareTo(smaller) > 0);
        Assert.Equal(0, smaller.CompareTo(smaller));

        Span<char> chars = stackalloc char[36];
        Assert.True(smaller.TryFormat(chars, out var charsWritten, default, null));
        Assert.Equal(36, charsWritten);
        Assert.Equal(smaller.Value.ToString("D"), new string(chars));
        Assert.Equal($"{smaller:N}", smaller.Value.ToString("N"));
        Assert.Equal(smaller.Value.ToString("N"), smaller.ToString("N", null));

        Span<byte> utf8 = stackalloc byte[32];
        Assert.True(smaller.TryFormat(utf8, out var bytesWritten, "N", null));
        Assert.Equal(32, bytesWritten);
        Assert.Equal(smaller.Value.ToString("N"), Encoding.UTF8.GetString(utf8));

        Assert.True(JobId.TryParse(chars, null, out var parsedSpan));
        Assert.Equal(smaller, parsedSpan);
        Assert.True(JobId.TryParse(smaller.ToString("N", null), null, out var parsedStr));
        Assert.Equal(smaller, parsedStr);
        Assert.Equal(smaller, JobId.Parse(chars, null));
        Assert.Equal(smaller, JobId.Parse(smaller.ToString(), null));
        Assert.False(JobId.TryParse("not-a-guid".AsSpan(), null, out _));
        Assert.False(JobId.TryParse((string?)null, null, out _));
    }

    [Fact]
    public void BatchId_supports_span_utf8_formatting_parsing_and_comparison()
    {
        var smaller = new BatchId(new Guid("00000000-0000-0000-0000-000000000001"));
        var larger = new BatchId(new Guid("00000000-0000-0000-0000-000000000002"));

        Assert.True(smaller.CompareTo(larger) < 0);
        Assert.True(larger.CompareTo(smaller) > 0);
        Assert.Equal(0, smaller.CompareTo(smaller));

        Span<char> chars = stackalloc char[36];
        Assert.True(smaller.TryFormat(chars, out var charsWritten, default, null));
        Assert.Equal(36, charsWritten);
        Assert.Equal(smaller.Value.ToString("D"), new string(chars));
        Assert.Equal($"{smaller:N}", smaller.Value.ToString("N"));
        Assert.Equal(smaller.Value.ToString("N"), smaller.ToString("N", null));

        Span<byte> utf8 = stackalloc byte[32];
        Assert.True(smaller.TryFormat(utf8, out var bytesWritten, "N", null));
        Assert.Equal(32, bytesWritten);
        Assert.Equal(smaller.Value.ToString("N"), Encoding.UTF8.GetString(utf8));

        Assert.True(BatchId.TryParse(chars, null, out var parsedSpan));
        Assert.Equal(smaller, parsedSpan);
        Assert.True(BatchId.TryParse(smaller.ToString("N", null), null, out var parsedStr));
        Assert.Equal(smaller, parsedStr);
        Assert.Equal(smaller, BatchId.Parse(chars, null));
        Assert.Equal(smaller, BatchId.Parse(smaller.ToString(), null));
        Assert.False(BatchId.TryParse("not-a-guid".AsSpan(), null, out _));
        Assert.False(BatchId.TryParse((string?)null, null, out _));
    }

    [Fact]
    public void UnknownJobException_carries_name()
    {
        var e = new UnknownJobException("a.b");
        Assert.Equal("a.b", e.JobName);
        Assert.Contains("a.b", e.Message);
    }

    [Fact]
    public void JobAttribute_TimeoutSeconds_defaults_to_zero_and_is_settable()
    {
        Assert.Equal(0, new JobAttribute("a.job").TimeoutSeconds);
        Assert.Equal(30, new JobAttribute("a.job") { TimeoutSeconds = 30 }.TimeoutSeconds);
    }

    [Fact]
    public void JobDescriptor_TimeoutSeconds_defaults_to_zero_and_participates_in_SameAs()
    {
        var a = new JobDescriptor("x", "q", 3, 1, [1, 2]);
        var b = a with { TimeoutSeconds = 30 };

        Assert.Equal(0, a.TimeoutSeconds);
        Assert.Equal(30, b.TimeoutSeconds);
        Assert.False(a.SameAs(b));
        Assert.False(b.SameAs(a));
        Assert.True(b.SameAs(new JobDescriptor("x", "q", 3, 1, [1, 2]) { TimeoutSeconds = 30 }));
        Assert.Contains("TimeoutSeconds = 30", b.ToString());
    }

    [Fact]
    public void JobAbortedException_carries_message_and_inner_and_is_not_sealed()
    {
        var inner = new InvalidOperationException("root");
        var e = new JobAbortedException("retry is pointless", inner);

        Assert.Equal("retry is pointless", e.Message);
        Assert.Same(inner, e.InnerException);
        Assert.Null(new JobAbortedException("m").InnerException);
        Assert.False(typeof(JobAbortedException).IsSealed);
    }

    [Fact]
    public void JobArgumentsException_carries_message_and_inner()
    {
        var inner = new FormatException("bad json");
        var e = new JobArgumentsException("cannot deserialize", inner);

        Assert.Equal("cannot deserialize", e.Message);
        Assert.Same(inner, e.InnerException);
        Assert.Null(new JobArgumentsException("m").InnerException);
        Assert.True(typeof(JobArgumentsException).IsSealed);
    }

    [Fact]
    public void JobInfo_defaults_and_preserves_headers_and_cancel_reason()
    {
        var id = JobId.New();
        var now = DateTimeOffset.UtcNow;
        using var doc = System.Text.Json.JsonDocument.Parse("{}");
        var withoutMetadata = new JobInfo(
            id, "n", "default", 0, JobState.Enqueued, 0, 3, now, now, null, null, null, null, false, doc.RootElement, []);

        Assert.Null(withoutMetadata.Headers);
        Assert.Null(withoutMetadata.CancelReason);

        var headers = new Dictionary<string, string> { ["trace"] = "abc" };
        var withMetadata = withoutMetadata with { Headers = headers, CancelReason = "operator" };

        Assert.Same(headers, withMetadata.Headers);
        Assert.Equal("operator", withMetadata.CancelReason);
    }
}
