using System.Diagnostics.CodeAnalysis;

namespace PgBolt;

/// <summary>Identifies a job with a client-generated UUIDv7.</summary>
/// <param name="Value">Underlying UUIDv7 value.</param>
public readonly record struct JobId(Guid Value) :
    ISpanFormattable,
    IUtf8SpanFormattable,
    IComparable<JobId>,
    ISpanParsable<JobId>
{
    /// <summary>Creates a new <see cref="JobId"/> backed by a fresh UUIDv7.</summary>
    /// <returns>A newly generated job identifier.</returns>
    public static JobId New() => new(Guid.CreateVersion7());

    /// <inheritdoc />
    public int CompareTo(JobId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString();

    /// <inheritdoc />
    public string ToString(string? format, IFormatProvider? formatProvider) =>
        Value.ToString(format, formatProvider);

    /// <inheritdoc />
    public bool TryFormat(Span<char> destination, out int charsWritten, ReadOnlySpan<char> format, IFormatProvider? provider) =>
        Value.TryFormat(destination, out charsWritten, format);

    /// <inheritdoc />
    public bool TryFormat(Span<byte> utf8Destination, out int bytesWritten, ReadOnlySpan<char> format, IFormatProvider? provider) =>
        Value.TryFormat(utf8Destination, out bytesWritten, format);

    /// <inheritdoc />
    public static JobId Parse(string s, IFormatProvider? provider) =>
        new(Guid.Parse(s, provider));

    /// <inheritdoc />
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

    /// <inheritdoc />
    public static JobId Parse(ReadOnlySpan<char> s, IFormatProvider? provider) =>
        new(Guid.Parse(s, provider));

    /// <inheritdoc />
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
