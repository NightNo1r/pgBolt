using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization.Metadata;

namespace PgBolt;

/// <summary>Metadata for a [Job] type, populated by generated code without reflection.</summary>
/// <typeparam name="TArgs">Job argument contract type.</typeparam>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class JobMetadata<TArgs>
{
    private sealed record Entry(JobDescriptor Descriptor, JsonTypeInfo<TArgs>? TypeInfo);

    private static volatile Entry? _entry;

    /// <summary>Registered job descriptor, or null if not yet registered.</summary>
    public static JobDescriptor? Descriptor => _entry?.Descriptor;

    /// <summary>Registered AOT JSON type info for <typeparamref name="TArgs"/>, or null if unavailable.</summary>
    public static JsonTypeInfo<TArgs>? TypeInfo => _entry?.TypeInfo;

    /// <summary>Attempts to retrieve the registered descriptor and JSON type info.</summary>
    /// <param name="descriptor">Registered descriptor when the method returns true.</param>
    /// <param name="typeInfo">Registered JSON type info when available.</param>
    /// <returns>True if metadata has been registered for <typeparamref name="TArgs"/>.</returns>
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

/// <summary>Thread-safe registry used by generated code to populate <see cref="JobMetadata{TArgs}"/>.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class JobMetadataRegistry
{
    private static readonly Lock Gate = new();

    /// <summary>Registers or merges descriptor and JSON type metadata for <typeparamref name="TArgs"/>.</summary>
    /// <typeparam name="TArgs">Job argument contract type.</typeparam>
    /// <param name="descriptor">Static descriptor matching <see cref="JobAttribute"/>.</param>
    /// <param name="typeInfo">Generated JSON type info, or null in contracts-only assemblies.</param>
    public static void Register<TArgs>(JobDescriptor descriptor, JsonTypeInfo<TArgs>? typeInfo)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        lock (Gate)
            JobMetadata<TArgs>.Merge(descriptor, typeInfo);
    }
}
