using System.Buffers;
using System.Text.Encodings.Web;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Formats action notifications for the HX-Trigger response header (§7).</summary>
internal static class DashboardNotify
{
    private const string Prefix = "{\"pgbolt:notify\":\"";
    private const string Suffix = "\"}";
    private const int StackBufferSize = 512;

    /// <summary>Returns JSON {"pgbolt:notify": message}. The default encoder escapes non-ASCII characters as \uXXXX because Kestrel rejects non-ASCII header values.</summary>
    public static string Header(string message)
    {
        Span<char> buf = stackalloc char[StackBufferSize];
        Prefix.CopyTo(buf);

        var dest = buf[Prefix.Length..^Suffix.Length];
        var status = JavaScriptEncoder.Default.Encode(message, dest, out _, out var written);
        if (status == OperationStatus.Done)
        {
            Suffix.CopyTo(buf[(Prefix.Length + written)..]);
            return new string(buf[..(Prefix.Length + written + Suffix.Length)]);
        }

        // Fall back to heap allocation when encoded message exceeds the stack buffer.
        return string.Concat(Prefix, JavaScriptEncoder.Default.Encode(message), Suffix);
    }
}
