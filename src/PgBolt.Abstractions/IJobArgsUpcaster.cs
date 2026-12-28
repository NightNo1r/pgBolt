namespace PgBolt;

/// <summary>Transforms older versions of JSON job arguments before deserialization.</summary>
public interface IJobArgsUpcaster
{
    bool CanUpcast(string jobType);
    ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8);
}
