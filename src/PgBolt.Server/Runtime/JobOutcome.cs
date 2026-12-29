namespace PgBolt.Server.Runtime;

/// <summary>Outcome of a single job attempt (§5.2), routed to CompletionSink.</summary>
internal abstract record JobOutcome
{
    /// <summary>Success: batched ack (core §5.3).</summary>
    public sealed record Ack : JobOutcome
    {
        public static readonly Ack Instance = new();
    }

    /// <summary>Retry after <paramref name="Delay"/> (core §5.4); Kind is Retry or NoExecutor.</summary>
    public sealed record Retry(TimeSpan Delay, JobEventKind Kind, string? Message, string? Exception) : JobOutcome;

    /// <summary>Terminal failure (core §5.4); Kind is Failed or NoExecutor.</summary>
    public sealed record Fail(JobEventKind Kind, string? Message, string? Exception) : JobOutcome;

    /// <summary>Cancellation confirmation (§7.2).</summary>
    public sealed record ConfirmCancel(string? Message) : JobOutcome;

    /// <summary>Release back to the queue without consuming an attempt (§7.1).</summary>
    public sealed record Release(bool Ran) : JobOutcome
    {
        public static readonly Release RanTrue = new(true);
        public static readonly Release RanFalse = new(false);

        public static Release Of(bool ran) => ran ? RanTrue : RanFalse;
    }
}
