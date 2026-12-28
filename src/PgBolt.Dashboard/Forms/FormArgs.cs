using System.Buffers;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Http;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Forms;

/// <summary>
/// Reads args.{Path} form fields. A blank nullable field becomes null even if required. An optional blank field is
/// omitted and a required non-nullable field reports an error. A nullable object with all fields blank becomes null.
/// bestEffort preserves unparsed values as strings for JSON prefill. Dates and UUIDs stay strings for ArgsValidator to
/// check.
/// </summary>
internal static class FormArgs
{
    public static (JsonObject Args, IReadOnlyList<FieldError> Errors) Read(IReadOnlyList<FormField> fields, IFormCollection form,
        bool bestEffort, DashboardLanguage lang = DashboardLanguage.English)
    {
        List<FieldError>? errors = null;
        var args = ReadObject(fields, form, bestEffort, lang, ref errors, out _);
        return (args, errors ?? (IReadOnlyList<FieldError>)[]);
    }

    /// <summary>Writes form fields directly into pooled UTF-8 JSON and parses into an owned JsonDocument.</summary>
    public static (JsonDocument Document, IReadOnlyList<FieldError> Errors) ReadDocument(IReadOnlyList<FormField> fields,
        IFormCollection form, DashboardLanguage lang = DashboardLanguage.English)
    {
        List<FieldError>? errors = null;
        using var buffer = new PooledBufferWriter();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            WriteObject(writer, fields, form, lang, ref errors);
        }
        // Parse via Utf8JsonReader so JsonDocument copies bytes into its own storage instead of aliasing the pooled array.
        var reader = new Utf8JsonReader(buffer.WrittenSpan);
        return (JsonDocument.ParseValue(ref reader), errors ?? (IReadOnlyList<FieldError>)[]);
    }

    private static JsonObject ReadObject(IReadOnlyList<FormField> fields, IFormCollection form, bool bestEffort, DashboardLanguage lang,
        ref List<FieldError>? errors, out bool hasAnyValue)
    {
        var obj = new JsonObject();
        hasAnyValue = false;
        foreach (var field in fields)
        {
            if (field.Kind == FieldKind.Object)
            {
                List<FieldError>? childErrors = null;
                var child = ReadObject(field.Children, form, bestEffort, lang, ref childErrors, out var childHasValue);
                if (field.Nullable && !childHasValue)
                {
                    obj[field.Name] = null;
                    continue;
                }
                if (childHasValue)
                {
                    hasAnyValue = true;
                }
                if (childErrors is not null)
                {
                    (errors ??= []).AddRange(childErrors);
                }
                obj[field.Name] = child;
                continue;
            }

            var text = form[field.FormKey].ToString();
            if (text.Length > 0)
            {
                hasAnyValue = true;
            }

            if (field.Kind == FieldKind.Boolean)
            {
                obj[field.Name] = text == "true";
            }
            else if (text.Length == 0)
            {
                if (field.Nullable)
                {
                    obj[field.Name] = null;
                }
                else if (field.Required && !bestEffort)
                {
                    (errors ??= []).Add(new(field.Path, DashboardText.ValRequired(lang)));
                }
            }
            else
            {
                var (value, error) = Parse(field.Kind, text, lang);
                if (error is null || bestEffort)
                {
                    obj[field.Name] = value ?? JsonValue.Create(text);
                }
                else
                {
                    (errors ??= []).Add(new(field.Path, error));
                }
            }
        }
        return obj;
    }

    private static void WriteObject(Utf8JsonWriter writer, IReadOnlyList<FormField> fields, IFormCollection form, DashboardLanguage lang,
        ref List<FieldError>? errors)
    {
        writer.WriteStartObject();
        foreach (var field in fields)
        {
            if (field.Kind == FieldKind.Object)
            {
                if (field.Nullable && IsEmpty(field, form))
                {
                    writer.WriteNull(field.Name);
                }
                else
                {
                    writer.WritePropertyName(field.Name);
                    WriteObject(writer, field.Children, form, lang, ref errors);
                }
                continue;
            }

            var text = form[field.FormKey].ToString();
            if (field.Kind == FieldKind.Boolean)
            {
                writer.WriteBoolean(field.Name, text == "true");
            }
            else if (text.Length == 0)
            {
                if (field.Nullable)
                {
                    writer.WriteNull(field.Name);
                }
                else if (field.Required)
                {
                    (errors ??= []).Add(new(field.Path, DashboardText.ValRequired(lang)));
                }
            }
            else
            {
                WriteValue(writer, field, text, lang, ref errors);
            }
        }
        writer.WriteEndObject();
    }

    private static void WriteValue(Utf8JsonWriter writer, FormField field, string text, DashboardLanguage lang,
        ref List<FieldError>? errors)
    {
        switch (field.Kind)
        {
            case FieldKind.Integer:
                if (long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l))
                {
                    writer.WriteNumber(field.Name, l);
                }
                else
                {
                    (errors ??= []).Add(new(field.Path, DashboardText.ValExpectedInteger(lang)));
                }
                break;
            case FieldKind.Number:
                if (decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d))
                {
                    writer.WriteNumber(field.Name, d);
                }
                else
                {
                    (errors ??= []).Add(new(field.Path, DashboardText.ValExpectedNumber(lang)));
                }
                break;
            default:
                writer.WriteString(field.Name, text);
                break;
        }
    }

    /// <summary>Tests for an empty field or an object containing only empty fields. An unchecked box counts as empty.</summary>
    private static bool IsEmpty(FormField field, IFormCollection form)
    {
        if (field.Kind != FieldKind.Object)
        {
            return form[field.FormKey].ToString().Length == 0;
        }
        foreach (var child in field.Children)
        {
            if (!IsEmpty(child, form))
            {
                return false;
            }
        }
        return true;
    }

    /// <summary>The field value or its parse error message.</summary>
    private static (JsonNode? Value, string? Error) Parse(FieldKind kind, string text, DashboardLanguage lang) => kind switch
    {
        FieldKind.Integer => long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l)
            ? (JsonValue.Create(l), null) : (null, DashboardText.ValExpectedInteger(lang)),
        FieldKind.Number => decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d)
            ? (JsonValue.Create(d), null) : (null, DashboardText.ValExpectedNumber(lang)),
        _ => (JsonValue.Create(text), null),
    };

    private sealed class PooledBufferWriter : IBufferWriter<byte>, IDisposable
    {
        private byte[] _buffer = ArrayPool<byte>.Shared.Rent(1024);
        private int _written;

        public ReadOnlySpan<byte> WrittenSpan => _buffer.AsSpan(0, _written);

        public void Advance(int count) => _written += count;

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _buffer.AsMemory(_written);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _buffer.AsSpan(_written);
        }

        public void Dispose()
        {
            var buffer = _buffer;
            _buffer = [];
            if (buffer.Length > 0)
                ArrayPool<byte>.Shared.Return(buffer);
        }

        private void EnsureCapacity(int sizeHint)
        {
            var required = Math.Max(sizeHint, 256);
            if (_buffer.Length - _written >= required)
                return;
            var next = ArrayPool<byte>.Shared.Rent(Math.Max(_buffer.Length * 2, _written + required));
            _buffer.AsSpan(0, _written).CopyTo(next);
            ArrayPool<byte>.Shared.Return(_buffer);
            _buffer = next;
        }
    }
}
