using System.Globalization;
using System.Text;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Classifies the outcome of an attempt from the error and cancellation reason. CompletionSink handles success when the
/// executor completes the job itself.
/// </summary>
internal static class OutcomeClassifier
{
    private const int MaxTextBytes = 8192;

    public static JobOutcome Classify(Execution execution, CancelReason reason, Exception? error, RetryDecider retry, TimeSpan? timeout,
        IJobArgsRedactor? redactor = null)
    {
        if (error is null)
            return JobOutcome.Ack.Instance;

        if (reason == CancelReason.CancelRequested)
            return new JobOutcome.ConfirmCancel(RedactAndTruncate(redactor, execution.Job.Type, execution.CancelReasonMessage ?? error.Message));
        if (reason == CancelReason.Shutdown && error is OperationCanceledException)
            return JobOutcome.Release.RanTrue;
        if (error is JobAbortedException or JobArgumentsException)
            return new JobOutcome.Fail(JobEventKind.Failed,
                RedactAndTruncate(redactor, execution.Job.Type, error.Message),
                RedactAndTruncate(redactor, execution.Job.Type, error.ToString()));

        var message = reason switch
        {
            CancelReason.Timeout when execution.CancelReasonMessage is { } msg => msg,
            CancelReason.Timeout when timeout is { } t =>
                string.Create(CultureInfo.InvariantCulture, $"timeout after {t.TotalSeconds:0.###} s"),
            CancelReason.HeartbeatLost => "cancelled: lease renewal not confirmed",
            _ => error.Message,
        };
        return RetryOrFail(execution, error, retry, message, JobEventKind.Retry, JobEventKind.Failed, redactor);
    }

    public static JobOutcome NoExecutor(Execution execution, JobExecutorNotFoundException error, RetryDecider retry,
        IJobArgsRedactor? redactor = null) =>
        RetryOrFail(execution, error, retry, error.Message, JobEventKind.NoExecutor, JobEventKind.NoExecutor, redactor);

    /// <summary>
    /// Truncates to 8 KiB (8192 UTF-8 bytes) at a code point boundary, preserving surrogate pairs. Replaces unpaired
    /// surrogates with U+FFFD so Npgsql's strict UTF-8 encoder can send the text on every attempt.
    /// </summary>
    public static string Truncate(string? text)
    {
        if (text is null)
            return string.Empty;
        text = ReplaceLoneSurrogates(text);
        if (text.Length <= MaxTextBytes / 3 || Encoding.UTF8.GetByteCount(text) <= MaxTextBytes)
            return text;
        var bytes = 0;
        var length = 0;
        while (length < text.Length)
        {
            var rune = Rune.GetRuneAt(text, length);   // после замены текст — валидный UTF-16
            if (bytes + rune.Utf8SequenceLength > MaxTextBytes)
                break;
            bytes += rune.Utf8SequenceLength;
            length += rune.Utf16SequenceLength;
        }
        return text[..length];
    }

    /// <summary>
    /// Replaces each unpaired surrogate with U+FFFD (3 UTF-8 bytes, 1 UTF-16 code unit). Returns the original string when
    /// no replacements are needed.
    /// </summary>
    private static string ReplaceLoneSurrogates(string text)
    {
        var i = text.AsSpan().IndexOfAnyInRange('\uD800', '\uDFFF');
        if (i < 0)
            return text;
        StringBuilder? builder = null;
        var copied = 0;
        while (i < text.Length)
        {
            if (!char.IsSurrogate(text[i]))
            {
                i++;
                continue;
            }
            if (Rune.TryGetRuneAt(text, i, out var pair))
            {
                i += pair.Utf16SequenceLength;          // валидная пара — остаётся
                continue;
            }
            builder ??= new StringBuilder(text.Length);
            builder.Append(text, copied, i - copied).Append('\uFFFD');
            i++;
            copied = i;
        }
        return builder is null ? text : builder.Append(text, copied, text.Length - copied).ToString();
    }

    internal static string RedactSafe(IJobArgsRedactor redactor, string jobType, string text)
    {
        try
        {
            return redactor.RedactException(jobType, text) ?? string.Empty;
        }
        catch
        {
            return "[redaction failed]";
        }
    }

    private static string RedactAndTruncate(IJobArgsRedactor? redactor, string jobType, string? text)
    {
        if (text is null)
        {
            return string.Empty;
        }
        if (redactor is not null)
        {
            text = RedactSafe(redactor, jobType, text);
        }
        return Truncate(text);
    }

    private static JobOutcome RetryOrFail(Execution execution, Exception error, RetryDecider retry, string message,
        JobEventKind retryKind, JobEventKind failKind, IJobArgsRedactor? redactor)
    {
        var job = execution.Job;
        var text = RedactAndTruncate(redactor, job.Type, message);
        var details = RedactAndTruncate(redactor, job.Type, error.ToString());
        var context = new JobRetryContext(job.Type, execution.Queue, job.Attempt, job.MaxAttempts, error);
        return job.Attempt < job.MaxAttempts && retry.GetDelay(context, job.RetryDelaysSeconds) is { } delay
            ? new JobOutcome.Retry(delay, retryKind, text, details)
            : new JobOutcome.Fail(failKind, text, details);
    }
}
