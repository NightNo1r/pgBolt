using System.Diagnostics.CodeAnalysis;

namespace PgBolt;

/// <summary>Identifies a job with a client-generated UUIDv7.</summary>
public readonly record struct JobId(Guid Value) :
    ISpanFormattable,
    IUtf8SpanFormattable,
    IComparable<JobId>,
    ISpanParsable<JobId>
{
    public static JobId New() => new(Guid.CreateVersion7());

    public int CompareTo(JobId other) => Value.CompareTo(other.Value);

    public override string ToString() => Value.ToString();

    public string ToString(string? format, IFormatProvider? formatProvider) =>
        Value.ToString(format, formatProvider);

    public bool TryFormat(Span<char> destination, out int charsWritten, ReadOnlySpan<char> format, IFormatProvider? provider) =>
        Value.TryFormat(destination, out charsWritten, format);

    public bool TryFormat(Span<byte> utf8Destination, out int bytesWritten, ReadOnlySpan<char> format, IFormatProvider? provider) =>
        Value.TryFormat(utf8Destination, out bytesWritten, format);

    public static JobId Parse(string s, IFormatProvider? provider) =>
        new(Guid.Parse(s, provider));

    public static bool TryParse([NotNullWhen(true)] string? s, IFormatProvider? provider, out JobId result)
    {
        if (Guid.TryParse(s, provider, out var guid))
        {
            result = new JobId(guid);
            return true;
        }

        result = default;
        return false;
    }

    public static JobId Parse(ReadOnlySpan<char> s, IFormatProvider? provider) =>
        new(Guid.Parse(s, provider));

    public static bool TryParse(ReadOnlySpan<char> s, IFormatProvider? provider, out JobId result)
    {
        if (Guid.TryParse(s, provider, out var guid))
        {
            result = new JobId(guid);
            return true;
        }

        result = default;
        return false;
    }
}
