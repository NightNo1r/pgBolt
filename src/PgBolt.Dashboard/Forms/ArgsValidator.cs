using System.Text.Json;

namespace PgBolt.Dashboard.Forms;

/// <summary>
/// Validates required fields, types, enums and formats against the supported schema subset before enqueueing (§8).
/// Extra properties are ignored here. Final validation runs at execution and can raise JobArgumentsException.
/// </summary>
internal static class ArgsValidator
{
    public static IReadOnlyList<FieldError> Validate(IReadOnlyList<FormField> fields, JsonElement args)
    {
        if (args.ValueKind != JsonValueKind.Object)
            return [new("", "expected an object")];
        List<FieldError>? errors = null;
        ValidateObject(fields, args, ref errors);
        return errors ?? (IReadOnlyList<FieldError>)[];
    }

    private static void ValidateObject(IReadOnlyList<FormField> fields, JsonElement obj, ref List<FieldError>? errors)
    {
        foreach (var field in fields)
        {
            if (!obj.TryGetProperty(field.Name, out var value))
            {
                if (field.Required)
                    (errors ??= []).Add(new(field.Path, "required field"));
                continue;
            }
            if (value.ValueKind == JsonValueKind.Null)
            {
                if (!field.Nullable)
                    (errors ??= []).Add(new(field.Path, "cannot be null"));
                continue;
            }
            if (field.Kind == FieldKind.Object && value.ValueKind == JsonValueKind.Object)
            {
                ValidateObject(field.Children, value, ref errors);
                continue;
            }
            if (Error(field, value) is { } message)
                (errors ??= []).Add(new(field.Path, message));
        }
    }

    private static string? Error(FormField field, JsonElement value) => field.Kind switch
    {
        FieldKind.String when value.ValueKind != JsonValueKind.String => "expected a string",
        // Parsed with System.Text.Json rules to match deserialization at job execution time.
        FieldKind.DateTime when value.ValueKind != JsonValueKind.String || !value.TryGetDateTimeOffset(out _) => "expected an ISO 8601 timestamp",
        FieldKind.Uuid when value.ValueKind != JsonValueKind.String || !value.TryGetGuid(out _) => "expected a UUID",
        FieldKind.Integer when value.ValueKind != JsonValueKind.Number || !value.TryGetInt64(out _) => "expected an integer",
        FieldKind.Number when value.ValueKind != JsonValueKind.Number => "expected a number",
        FieldKind.Boolean when value.ValueKind is not (JsonValueKind.True or JsonValueKind.False) => "expected true or false",
        FieldKind.Enum when value.ValueKind != JsonValueKind.String || !EnumContains(field.EnumValues, value) => "value is not in the list",
        FieldKind.Object => "expected an object",
        _ => null,
    };

    private static bool EnumContains(IReadOnlyList<string?> enumValues, JsonElement value)
    {
        foreach (var option in enumValues)
        {
            if (option is not null && value.ValueEquals(option))
                return true;
        }
        return false;
    }
}
