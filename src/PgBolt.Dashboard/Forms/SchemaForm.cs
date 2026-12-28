using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Text.Json;

namespace PgBolt.Dashboard.Forms;

/// <summary>
/// Builds enqueue form fields from a job's args JSON schema (JsonSchemaExporter output, §8).
/// Returns null when the schema uses features outside the supported subset (falling back to JSON mode).
/// </summary>
internal static class SchemaForm
{
    private const int MaxCacheEntries = 512;

    private static readonly FrozenSet<string> Keywords = FrozenSet.ToFrozenSet(
        ["type", "properties", "required", "enum", "format", "pattern", "title", "description", "default", "$comment"],
        StringComparer.Ordinal);

    private static readonly ConcurrentDictionary<string, IReadOnlyList<FormField>?> Cache = new(StringComparer.Ordinal);

    [Flags]
    private enum JsonTypeMask : byte
    {
        None = 0,
        Null = 1 << 0,
        String = 1 << 1,
        Integer = 1 << 2,
        Number = 1 << 3,
        Boolean = 1 << 4,
        Object = 1 << 5,
        Other = 1 << 6,
    }

    public static IReadOnlyList<FormField>? TryBuild(string argsSchemaJson)
    {
        if (Cache.TryGetValue(argsSchemaJson, out var cached))
            return cached;

        IReadOnlyList<FormField>? built;
        try
        {
            using var doc = JsonDocument.Parse(argsSchemaJson);
            built = doc.RootElement.ValueKind == JsonValueKind.Object
                && Parse(doc.RootElement, "", "", required: true) is { Kind: FieldKind.Object } field
                ? field.Children
                : null;
        }
        catch (JsonException)
        {
            built = null;
        }

        if (Cache.Count < MaxCacheEntries)
            Cache.TryAdd(argsSchemaJson, built);
        return built;
    }

    private static FormField? Parse(JsonElement schema, string path, string name, bool required)
    {
        if (schema.ValueKind != JsonValueKind.Object)
            return null;

        JsonElement typeEl = default;
        JsonElement enumEl = default;
        JsonElement formatEl = default;
        JsonElement propertiesEl = default;
        JsonElement requiredEl = default;
        var hasType = false;
        var hasEnum = false;
        var hasFormat = false;
        var hasPattern = false;
        var hasProperties = false;
        var hasRequired = false;

        foreach (var prop in schema.EnumerateObject())
        {
            if (!Keywords.Contains(prop.Name))
                return null;
            switch (prop.Name)
            {
                case "type":
                    typeEl = prop.Value;
                    hasType = true;
                    break;
                case "enum":
                    enumEl = prop.Value;
                    hasEnum = true;
                    break;
                case "format":
                    formatEl = prop.Value;
                    hasFormat = true;
                    break;
                case "pattern":
                    hasPattern = true;
                    break;
                case "properties":
                    propertiesEl = prop.Value;
                    hasProperties = true;
                    break;
                case "required":
                    requiredEl = prop.Value;
                    hasRequired = true;
                    break;
            }
        }

        if (!TryTypes(hasType, typeEl, out var types))
            return null;
        var nullable = (types & JsonTypeMask.Null) != 0;
        types &= ~JsonTypeMask.Null;

        if (hasEnum)
        {
            if (enumEl.ValueKind != JsonValueKind.Array || (types & ~JsonTypeMask.String) != 0 || hasProperties)
                return null;
            var options = new List<string?>();
            var enumHasNull = false;
            foreach (var v in enumEl.EnumerateArray())
            {
                if (v.ValueKind == JsonValueKind.Null)
                {
                    options.Add(null);
                    enumHasNull = true;
                }
                else if (v.ValueKind == JsonValueKind.String)
                {
                    options.Add(v.GetString());
                }
                else
                {
                    return null;
                }
            }
            return new(path, name, FieldKind.Enum, required, nullable || enumHasNull, options, []);
        }

        // pattern is allowed only for integer/number types that permit reading from string (JsonNumberHandling.AllowReadingFromString).
        var fromString = types is (JsonTypeMask.String | JsonTypeMask.Integer) or (JsonTypeMask.String | JsonTypeMask.Number);
        if (fromString)
            types &= ~JsonTypeMask.String;
        else if (hasPattern)
            return null;

        FieldKind kind;
        switch (types)
        {
            case JsonTypeMask.String:
                kind = hasFormat && formatEl.ValueKind == JsonValueKind.String
                    ? formatEl.ValueEquals("date-time") ? FieldKind.DateTime
                    : formatEl.ValueEquals("uuid") ? FieldKind.Uuid
                    : FieldKind.String
                    : FieldKind.String;
                break;
            case JsonTypeMask.Integer:
                kind = FieldKind.Integer;
                break;
            case JsonTypeMask.Number:
                kind = FieldKind.Number;
                break;
            case JsonTypeMask.Boolean:
                kind = FieldKind.Boolean;
                break;
            case JsonTypeMask.Object:
                kind = FieldKind.Object;
                break;
            default:
                return null;
        }

        if (kind != FieldKind.Object)
            return hasProperties ? null : new(path, name, kind, required, nullable, [], []);

        if (!hasProperties || propertiesEl.ValueKind != JsonValueKind.Object)
            return null;
        if (hasRequired && requiredEl.ValueKind is not (JsonValueKind.Array or JsonValueKind.Null))
            return null;

        HashSet<string>? requiredNames = null;
        if (hasRequired && requiredEl.ValueKind == JsonValueKind.Array)
        {
            requiredNames = new HashSet<string>(StringComparer.Ordinal);
            foreach (var item in requiredEl.EnumerateArray())
            {
                if (item.ValueKind == JsonValueKind.String && item.GetString() is { } reqName)
                    requiredNames.Add(reqName);
            }
        }

        var children = new List<FormField>();
        foreach (var childProp in propertiesEl.EnumerateObject())
        {
            var childName = childProp.Name;
            var childPath = path.Length == 0 ? childName : $"{path}.{childName}";
            var childRequired = requiredNames is not null && requiredNames.Contains(childName);
            var child = Parse(childProp.Value, childPath, childName, childRequired);
            if (child is null)
                return null;
            children.Add(child);
        }
        return new(path, name, FieldKind.Object, required, nullable, [], children);
    }

    /// <summary>Parses schema type as a string or array of strings; absent type returns empty mask (allowed only for enum).</summary>
    private static bool TryTypes(bool hasType, JsonElement node, out JsonTypeMask types)
    {
        types = JsonTypeMask.None;
        if (!hasType || node.ValueKind == JsonValueKind.Null)
            return true;
        if (node.ValueKind == JsonValueKind.String)
        {
            types = ParseType(node);
            return true;
        }
        if (node.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in node.EnumerateArray())
            {
                if (item.ValueKind != JsonValueKind.String)
                    return false;
                types |= ParseType(item);
            }
            return true;
        }
        return false;
    }

    private static JsonTypeMask ParseType(JsonElement element) =>
        element.ValueEquals("null") ? JsonTypeMask.Null
        : element.ValueEquals("string") ? JsonTypeMask.String
        : element.ValueEquals("integer") ? JsonTypeMask.Integer
        : element.ValueEquals("number") ? JsonTypeMask.Number
        : element.ValueEquals("boolean") ? JsonTypeMask.Boolean
        : element.ValueEquals("object") ? JsonTypeMask.Object
        : JsonTypeMask.Other;
}
