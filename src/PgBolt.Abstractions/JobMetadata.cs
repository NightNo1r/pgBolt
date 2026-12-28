using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization.Metadata;

namespace PgBolt;

/// <summary>Metadata for a [Job] type, populated by generated code without reflection.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class JobMetadata<TArgs>
{
    private sealed record Entry(JobDescriptor Descriptor, JsonTypeInfo<TArgs>? TypeInfo);

    private static volatile Entry? _entry;

    public static JobDescriptor? Descriptor => _entry?.Descriptor;
    public static JsonTypeInfo<TArgs>? TypeInfo => _entry?.TypeInfo;

    public static bool TryGet([NotNullWhen(true)] out JobDescriptor? descriptor, out JsonTypeInfo<TArgs>? typeInfo)
    {
        if (_entry is { } entry)
        {
            descriptor = entry.Descriptor;
            typeInfo = entry.TypeInfo;
            return true;
        }

        descriptor = null;
        typeInfo = null;
        return false;
    }

    internal static void Merge(JobDescriptor descriptor, JsonTypeInfo<TArgs>? typeInfo)
    {
        var current = _entry;
        if (current is null)
        {
            _entry = new Entry(descriptor, typeInfo);
            return;
        }

        if (!current.Descriptor.SameAs(descriptor))
        {
            throw new InvalidOperationException(
                $"Conflicting [Job] metadata for {typeof(TArgs).FullName}: '{current.Descriptor}' vs '{descriptor}'.");
        }

        if (typeInfo is not null && current.TypeInfo is null)
        {
            _entry = current with { TypeInfo = typeInfo };
        }
    }
}

[EditorBrowsable(EditorBrowsableState.Never)]
public static class JobMetadataRegistry
{
    private static readonly Lock Gate = new();

    public static void Register<TArgs>(JobDescriptor descriptor, JsonTypeInfo<TArgs>? typeInfo)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        lock (Gate)
            JobMetadata<TArgs>.Merge(descriptor, typeInfo);
    }
}
