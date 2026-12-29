using System.Text;

namespace PgBolt.Postgres.Storage;

/// <summary>Sanitizes lone UTF-16 surrogates and caps UTF-8 byte length for PostgreSQL text columns.</summary>
internal static class TextSanitizer
{
    public const int DefaultMaxBytes = 8192;

    public static string? SanitizeAndTruncate(string? value, int maxBytes = DefaultMaxBytes)
    {
        if (value is null)
        {
            return null;
        }

        if (value.Length == 0)
        {
            return value;
        }

        var hasInvalid = false;
        var byteCount = 0;
        var cutIndex = value.Length;
        var i = 0;

        while (i < value.Length)
        {
            var c = value[i];
            int charBytes;
            int step;

            if (c == '\0')
            {
                hasInvalid = true;
                charBytes = 3; // U+FFFD replacement character (PostgreSQL text rejects NUL 0x00)
                step = 1;
            }
            else if (char.IsHighSurrogate(c))
            {
                if (i + 1 < value.Length && char.IsLowSurrogate(value[i + 1]))
                {
                    charBytes = 4;
                    step = 2;
                }
                else
                {
                    hasInvalid = true;
                    charBytes = 3; // U+FFFD replacement character
                    step = 1;
                }
            }
            else if (char.IsLowSurrogate(c))
            {
                hasInvalid = true;
                charBytes = 3; // U+FFFD
                step = 1;
            }
            else if (c < 0x80)
            {
                charBytes = 1;
                step = 1;
            }
            else if (c < 0x800)
            {
                charBytes = 2;
                step = 1;
            }
            else
            {
                charBytes = 3;
                step = 1;
            }

            if (byteCount + charBytes > maxBytes)
            {
                cutIndex = i;
                break;
            }

            byteCount += charBytes;
            i += step;
        }

        if (!hasInvalid && cutIndex == value.Length)
        {
            return value;
        }

        var sb = new StringBuilder(Math.Min(cutIndex, value.Length));
        i = 0;
        while (i < cutIndex)
        {
            var c = value[i];
            if (c == '\0')
            {
                sb.Append('\uFFFD');
                i++;
            }
            else if (char.IsHighSurrogate(c))
            {
                if (i + 1 < cutIndex && char.IsLowSurrogate(value[i + 1]))
                {
                    sb.Append(c);
                    sb.Append(value[i + 1]);
                    i += 2;
                }
                else
                {
                    sb.Append('\uFFFD');
                    i++;
                }
            }
            else if (char.IsLowSurrogate(c))
            {
                sb.Append('\uFFFD');
                i++;
            }
            else
            {
                sb.Append(c);
                i++;
            }
        }

        return sb.ToString();
    }
}
