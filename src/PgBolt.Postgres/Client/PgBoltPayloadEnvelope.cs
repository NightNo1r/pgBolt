using System.Buffers;
using System.Text.Json;

namespace PgBolt.Postgres.Client;

/// <summary>
/// Wraps arbitrary binary ciphertext from <see cref="IJobPayloadProtector"/> in a valid JSON object envelope
/// so PostgreSQL <c>jsonb</c> columns never reject non-UTF-8 or non-JSON bytes or mutate payload formatting.
/// </summary>
internal static class PgBoltPayloadEnvelope
{
    internal const string PropertyName = "$pgbolt_enc";
    private static ReadOnlySpan<byte> PropertyNameUtf8 => "$pgbolt_enc"u8;

    public static byte[] Wrap(ReadOnlySpan<byte> protectedBytes)
    {
        var buffer = new ArrayBufferWriter<byte>((protectedBytes.Length * 4 / 3) + 24);
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteBase64String(PropertyNameUtf8, protectedBytes);
            writer.WriteEndObject();
        }

        return buffer.WrittenSpan.ToArray();
    }

    public static ReadOnlyMemory<byte> Unwrap(ReadOnlyMemory<byte> storedUtf8, IJobPayloadProtector protector, string jobType)
    {
        if (TryReadProtectedBytes(storedUtf8.Span, out var protectedBytes))
        {
            return protector.Unprotect(jobType, protectedBytes);
        }

        // Backward compatibility for unprotected legacy rows.
        return storedUtf8;
    }

    private static bool TryReadProtectedBytes(ReadOnlySpan<byte> utf8, out byte[] protectedBytes)
    {
        protectedBytes = [];
        if (utf8.IsEmpty)
        {
            return false;
        }

        var reader = new Utf8JsonReader(utf8);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        if (!reader.Read() || reader.TokenType != JsonTokenType.PropertyName)
        {
            return false;
        }

        if (!reader.ValueTextEquals(PropertyNameUtf8))
        {
            return false;
        }

        if (!reader.Read() || reader.TokenType != JsonTokenType.String)
        {
            return false;
        }

        if (!reader.TryGetBytesFromBase64(out var decoded))
        {
            throw new JsonException($"Protected payload envelope property '{PropertyName}' contains invalid base64.");
        }

        if (!reader.Read() || reader.TokenType != JsonTokenType.EndObject || reader.Read())
        {
            return false;
        }

        protectedBytes = decoded;
        return true;
    }
}
