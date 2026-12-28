using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace PgBolt.Postgres.Jobs;

internal sealed class JobsBuilder(IServiceCollection? services, JobRegistry registry, PgBoltOptions? options = null) : IPgBoltJobsBuilder
{
    public IPgBoltJobsBuilder AddExecutor<TArgs, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob>(
        JobDescriptor descriptor, JsonTypeInfo<TArgs> argsTypeInfo)
        where TJob : class, IJob<TArgs>
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        ArgumentNullException.ThrowIfNull(argsTypeInfo);

        var resolvedTypeInfo = ResolveTypeInfo(argsTypeInfo, options?.JsonSerializerOptions);
        if (registry.TryAdd(new JobExecutorRegistration(descriptor, typeof(TArgs), typeof(TJob), resolvedTypeInfo, Invoke)))
        {
            services?.TryAddScoped<TJob>();
        }

        JobMetadataRegistry.Register(descriptor, resolvedTypeInfo);
        return this;

        Task Invoke(IServiceProvider sp, ReadOnlyMemory<byte> args, JobContext context, CancellationToken ct)
        {
            var payload = ApplyUpcasters(sp, descriptor.Name, args);
            TArgs value;
            try
            {
                value = JsonSerializer.Deserialize(payload.Span, resolvedTypeInfo)
                        ?? throw new JobArgumentsException($"Arguments of job '{descriptor.Name}' deserialized to null.");
            }
            catch (Exception e) when (e is JsonException or NotSupportedException)
            {
                // Часть 3 §5.1 п. 6: ошибка аргументов — окончательный Failed, а не retry. Исключения самого
                // исполнителя сюда не попадают: он вызывается вне try.
                throw new JobArgumentsException($"Arguments of job '{descriptor.Name}' cannot be deserialized: {e.Message}", e);
            }

            var job = services is not null
                ? sp.GetRequiredService<TJob>()
                : sp.GetService<TJob>() ?? ActivatorUtilities.CreateInstance<TJob>(sp);
            return job.ExecuteAsync(value, context, ct);
        }
    }

    private static JsonTypeInfo<TArgs> ResolveTypeInfo<TArgs>(JsonTypeInfo<TArgs> fallback, JsonSerializerOptions? custom)
    {
        if (custom is null || custom.TypeInfoResolver is null)
        {
            return fallback;
        }

        return custom.TryGetTypeInfo(typeof(TArgs), out var resolved) && resolved is JsonTypeInfo<TArgs> typed
            ? typed
            : fallback;
    }

    private static ReadOnlyMemory<byte> ApplyUpcasters(IServiceProvider sp, string jobName, ReadOnlyMemory<byte> args)
    {
        var upcasters = sp.GetServices<IJobArgsUpcaster>();
        if (upcasters is ICollection<IJobArgsUpcaster> { Count: 0 })
        {
            return args;
        }

        var current = args;
        foreach (var upcaster in upcasters)
        {
            if (upcaster.CanUpcast(jobName))
            {
                current = upcaster.Upcast(jobName, current);
            }
        }

        return current;
    }
}
