using System.Text.Json;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Forms;

/// <summary>
/// Validates required fields, types, enums and formats against the supported schema subset before enqueueing (§8).
/// Extra properties are ignored here. Final validation runs at execution and can raise JobArgumentsException.
/// </summary>
internal static class ArgsValidator
{
    public static IReadOnlyList<FieldError> Validate(IReadOnlyList<FormField> fields, JsonElement args,
        DashboardLanguage lang = DashboardLanguage.English)
    {
        if (args.ValueKind != JsonValueKind.Object)
        {
            return [new("", DashboardText.ValExpectedObject(lang))];
        }
        List<FieldError>? errors = null;
        ValidateObject(fields, args, lang, ref errors);
        return errors ?? (IReadOnlyList<FieldError>)[];
    }

    private static void ValidateObject(IReadOnlyList<FormField> fields, JsonElement obj, DashboardLanguage lang,
        ref List<FieldError>? errors)
    {
        foreach (var field in fields)
        {
            if (!obj.TryGetProperty(field.Name, out var value))
            {
                if (field.Required)
                {
                    (errors ??= []).Add(new(field.Path, DashboardText.ValRequired(lang)));
                }
                continue;
            }
            if (value.ValueKind == JsonValueKind.Null)
            {
                if (!field.Nullable)
                {
                    (errors ??= []).Add(new(field.Path, DashboardText.ValNotNull(lang)));
                }
                continue;
            }
            if (field.Kind == FieldKind.Object && value.ValueKind == JsonValueKind.Object)
            {
                ValidateObject(field.Children, value, lang, ref errors);
                continue;
            }
            if (Error(field, value, lang) is { } message)
            {
                (errors ??= []).Add(new(field.Path, message));
            }
        }
    }

    private static string? Error(FormField field, JsonElement value, DashboardLanguage lang) => field.Kind switch
    {
        FieldKind.String when value.ValueKind != JsonValueKind.String => DashboardText.ValExpectedString(lang),
        // Parsed with System.Text.Json rules to match deserialization at job execution time.
        FieldKind.DateTime when value.ValueKind != JsonValueKind.String || !value.TryGetDateTimeOffset(out _) =>
            DashboardText.ValExpectedIso(lang),
        FieldKind.Uuid when value.ValueKind != JsonValueKind.String || !value.TryGetGuid(out _) => DashboardText.ValExpectedUuid(lang),
        FieldKind.Integer when value.ValueKind != JsonValueKind.Number || !value.TryGetInt64(out _) =>
            DashboardText.ValExpectedInteger(lang),
        FieldKind.Number when value.ValueKind != JsonValueKind.Number => DashboardText.ValExpectedNumber(lang),
        FieldKind.Boolean when value.ValueKind is not (JsonValueKind.True or JsonValueKind.False) => DashboardText.ValExpectedBool(lang),
        FieldKind.Enum when value.ValueKind != JsonValueKind.String || !EnumContains(field.EnumValues, value) =>
            DashboardText.ValEnumInvalid(lang),
        FieldKind.Object => DashboardText.ValExpectedObject(lang),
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
