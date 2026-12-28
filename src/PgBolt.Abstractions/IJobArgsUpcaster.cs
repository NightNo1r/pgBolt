namespace PgBolt;

/// <summary>Transforms older versions of JSON job arguments before deserialization.</summary>
public interface IJobArgsUpcaster
{
    /// <summary>Determines whether this upcaster applies to the given job type.</summary>
    /// <param name="jobType">Registered job type name.</param>
    /// <returns>True when <see cref="Upcast"/> should be invoked for payloads of this job type.</returns>
    bool CanUpcast(string jobType);

    /// <summary>Upcasts serialized UTF-8 JSON arguments to the current schema expected by the executor.</summary>
    /// <param name="jobType">Registered job type name.</param>
    /// <param name="argsUtf8">Original UTF-8 JSON payload bytes.</param>
    /// <returns>Upcast UTF-8 JSON payload bytes.</returns>
    ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8);
}
