using System.ComponentModel;

namespace PgBolt.Dashboard.Forms;

/// <summary>Internal dashboard type (not part of the public package contract): input kind for the enqueue form (§8).</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public enum FieldKind
{
    /// <summary>Plain text string field.</summary>
    String,
    /// <summary>ISO 8601 date-time field.</summary>
    DateTime,
    /// <summary>UUID identifier field.</summary>
    Uuid,
    /// <summary>Whole integer number field.</summary>
    Integer,
    /// <summary>Floating-point number field.</summary>
    Number,
    /// <summary>Boolean toggle field.</summary>
    Boolean,
    /// <summary>Enumerated choice field.</summary>
    Enum,
    /// <summary>Nested object field group.</summary>
    Object,
}

/// <summary>Internal dashboard type (not part of the public package contract): form field derived from args JSON schema; Path uses dotted notation.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed record FormField(string Path, string Name, FieldKind Kind, bool Required, bool Nullable, IReadOnlyList<string?> EnumValues,
    IReadOnlyList<FormField> Children)
{
    /// <summary>Precomputed form input name (<c>args.{Path}</c>).</summary>
    public string FormKey { get; } = Path.Length == 0 ? "" : "args." + Path;
}

/// <summary>Internal dashboard type (not part of the public package contract): validation error attached to a form field.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed record FieldError(string Path, string Message);
