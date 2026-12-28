using System.ComponentModel;

namespace PgBolt.Dashboard.Forms;

/// <summary>Internal dashboard type (not part of the public package contract): input kind for the enqueue form (§8).</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public enum FieldKind { String, DateTime, Uuid, Integer, Number, Boolean, Enum, Object }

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
