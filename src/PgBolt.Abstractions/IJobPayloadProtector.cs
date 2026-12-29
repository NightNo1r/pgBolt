namespace PgBolt;

/// <summary>Protects and unprotects serialized job arguments at rest (for example, envelope encryption).</summary>
public interface IJobPayloadProtector
{
    /// <summary>Transforms plaintext UTF-8 JSON arguments into the bytes stored in PostgreSQL.</summary>
    /// <param name="jobType">Registered job type name.</param>
    /// <param name="plainUtf8">Serialized UTF-8 JSON payload before protection.</param>
    /// <returns>Protected payload bytes to persist.</returns>
    ReadOnlyMemory<byte> Protect(string jobType, ReadOnlyMemory<byte> plainUtf8);

    /// <summary>Reverses <see cref="Protect"/> to recover plaintext UTF-8 JSON arguments for execution or inspection.</summary>
    /// <param name="jobType">Registered job type name.</param>
    /// <param name="storedUtf8">Protected payload bytes read from PostgreSQL.</param>
    /// <returns>Plaintext UTF-8 JSON payload bytes.</returns>
    ReadOnlyMemory<byte> Unprotect(string jobType, ReadOnlyMemory<byte> storedUtf8);
}
