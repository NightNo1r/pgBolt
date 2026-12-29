using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace PgBolt.Postgres.Client;

internal static class JobMetadataAccess
{
    public static (JobDescriptor Descriptor, JsonTypeInfo<TArgs> TypeInfo) Get<TArgs>() =>
        JobMetadata<TArgs>.TryGet(out var d, out var ti) && ti is not null
            ? (d, ti)
            : throw new InvalidOperationException(
                $"No PgBolt metadata for '{typeof(TArgs).FullName}'. Mark the type with [Job] and use it from an assembly " +
                "that references the PgBolt source generator and declares [assembly: PgBoltJsonContext(...)] including this type.");

    public static (JobDescriptor Descriptor, JsonTypeInfo<TArgs> TypeInfo) Get<TArgs>(
        JsonSerializerOptions? custom,
        ref ConcurrentDictionary<Type, JsonTypeInfo>? cache)
    {
        var (descriptor, fallback) = Get<TArgs>();
        if (custom is null)
        {
            return (descriptor, fallback);
        }

        var map = Volatile.Read(ref cache);
        if (map is null)
        {
            map = new ConcurrentDictionary<Type, JsonTypeInfo>();
            map = Interlocked.CompareExchange(ref cache, map, null) ?? map;
        }

        if (map.TryGetValue(typeof(TArgs), out var cached) && cached is JsonTypeInfo<TArgs> typed)
        {
            return (descriptor, typed);
        }

        var resolved = ResolveTypeInfo(fallback, custom);
        map[typeof(TArgs)] = resolved;
        return (descriptor, resolved);
    }

    /// <summary>
    /// Resolves <see cref="JsonTypeInfo{T}"/> honoring custom <see cref="JsonSerializerOptions"/> without reflection.
    /// If <paramref name="custom"/> has no resolver, clones it with the fallback's source-generated resolver.
    /// </summary>
    public static JsonTypeInfo<TArgs> ResolveTypeInfo<TArgs>(JsonTypeInfo<TArgs> fallback, JsonSerializerOptions? custom)
    {
        if (custom is null)
        {
            return fallback;
        }

        var options = custom.TypeInfoResolver is not null
            ? custom
            : fallback.Options.TypeInfoResolver is { } resolver
                ? new JsonSerializerOptions(custom) { TypeInfoResolver = resolver }
                : null;

        if (options is not null && options.TryGetTypeInfo(typeof(TArgs), out var resolved) && resolved is JsonTypeInfo<TArgs> typed)
        {
            return typed;
        }

        return fallback;
    }
}
