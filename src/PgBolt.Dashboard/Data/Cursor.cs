using System.Buffers.Binary;
using System.Buffers.Text;
using System.Text;
using PgBolt.Dashboard.Endpoints;

namespace PgBolt.Dashboard.Data;

/// <summary>Key fields stored in a cursor: Id; (At, Id); (Priority, At, Id); or Text.</summary>
internal enum CursorShape : byte { Id, AtId, PriorityAtId, Text }

/// <summary>
/// Opaque keyset pagination cursor (§6): base64url over version byte, shape byte, and big-endian shape fields —
/// Priority (int16), At (int64 UTC ticks), Id (16 bytes), or Text (UTF-8 up to 800 bytes).
/// </summary>
internal static class Cursor
{
    private const byte Version = 1;
    private const int HeaderLength = 2;
    private const int MaxTextBytes = 800;
    private const int MaxDecodedBytes = HeaderLength + MaxTextBytes;
    private const int MaxFixedBytes = HeaderLength + 2 + 8 + 16;
    private static readonly int MaxEncodedChars = Base64Url.GetEncodedLength(MaxDecodedBytes);
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    public static string Encode(ListKey key, CursorShape shape)
    {
        if (shape == CursorShape.Text)
        {
            var text = key.Text!;
            // Fast path: typical recurring ids fit in stackalloc buffer with zero intermediate byte[] allocation.
            Span<byte> buffer = stackalloc byte[MaxDecodedBytes];
            buffer[0] = Version;
            buffer[1] = (byte)shape;
            if (Encoding.UTF8.TryGetBytes(text, buffer[HeaderLength..], out var written))
                return Base64Url.EncodeToString(buffer[..(HeaderLength + written)]);

            var fallback = new byte[HeaderLength + Encoding.UTF8.GetByteCount(text)];
            fallback[0] = Version;
            fallback[1] = (byte)shape;
            Encoding.UTF8.GetBytes(text, fallback.AsSpan(HeaderLength));
            return Base64Url.EncodeToString(fallback);
        }

        var length = HeaderLength + FieldsLength(shape);
        Span<byte> bytes = stackalloc byte[MaxFixedBytes];
        bytes[0] = Version;
        bytes[1] = (byte)shape;
        var fields = bytes.Slice(HeaderLength, length - HeaderLength);
        if (shape == CursorShape.PriorityAtId)
        {
            BinaryPrimitives.WriteInt16BigEndian(fields, key.Priority!.Value);
            fields = fields[2..];
        }
        if (shape != CursorShape.Id)
        {
            BinaryPrimitives.WriteInt64BigEndian(fields, key.At!.Value.Ticks);
            fields = fields[8..];
        }
        key.Id.TryWriteBytes(fields, bigEndian: true, out _);
        return Base64Url.EncodeToString(bytes[..length]);
    }

    /// <summary>Returns null for null or empty values. Throws <see cref="DashboardBadRequestException"/> on invalid format or shape mismatch.</summary>
    public static ListKey? Decode(string? value, CursorShape shape)
    {
        if (string.IsNullOrEmpty(value))
            return null;
        // Reject oversized inputs before allocating or decoding to prevent unbounded memory DoS.
        if (value.Length > MaxEncodedChars)
            throw Invalid();
        Span<byte> buffer = stackalloc byte[MaxDecodedBytes];
        try
        {
            if (!Base64Url.TryDecodeFromChars(value, buffer, out var bytesWritten))
                throw Invalid();
            return Parse(buffer[..bytesWritten], shape);
        }
        catch (Exception e) when (e is FormatException or ArgumentException)
        {
            throw Invalid();
        }
    }

    private static ListKey Parse(ReadOnlySpan<byte> bytes, CursorShape shape)
    {
        if (bytes.Length < HeaderLength || bytes[0] != Version || bytes[1] != (byte)shape)
            throw Invalid();
        var fields = bytes[HeaderLength..];
        if (shape == CursorShape.Text)
            return fields.Length <= MaxTextBytes ? new ListKey(Guid.Empty, Text: StrictUtf8.GetString(fields)) : throw Invalid();
        if (fields.Length != FieldsLength(shape))
            throw Invalid();

        short? priority = null;
        DateTime? at = null;
        if (shape == CursorShape.PriorityAtId)
        {
            priority = BinaryPrimitives.ReadInt16BigEndian(fields);
            fields = fields[2..];
        }
        if (shape != CursorShape.Id)
        {
            at = new DateTime(BinaryPrimitives.ReadInt64BigEndian(fields), DateTimeKind.Utc);
            fields = fields[8..];
        }
        return new ListKey(new Guid(fields, bigEndian: true), at, priority);
    }

    private static int FieldsLength(CursorShape shape) => shape switch
    {
        CursorShape.Id => 16,
        CursorShape.AtId => 8 + 16,
        CursorShape.PriorityAtId => 2 + 8 + 16,
        _ => throw new ArgumentOutOfRangeException(nameof(shape), shape, null),
    };

    private static DashboardBadRequestException Invalid() => new("invalid cursor");
}
