using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization.Metadata;

namespace PgBolt;

/// <summary>Accepts registrations from the generated PgBoltJobRegistry.Register method.</summary>
public interface IPgBoltJobsBuilder
{
    /// <summary>Registers a job executor and its AOT JSON serialization metadata.</summary>
    /// <typeparam name="TArgs">Job argument contract type.</typeparam>
    /// <typeparam name="TJob">Job executor type implementing <see cref="IJob{TArgs}"/>.</typeparam>
    /// <param name="descriptor">Static job metadata derived from <see cref="JobAttribute"/>.</param>
    /// <param name="argsTypeInfo">Generated JSON type info for <typeparamref name="TArgs"/>.</param>
    /// <returns>The same builder instance for chaining.</returns>
    IPgBoltJobsBuilder AddExecutor<TArgs, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob>(
        JobDescriptor descriptor, JsonTypeInfo<TArgs> argsTypeInfo)
        where TJob : class, IJob<TArgs>;
}
