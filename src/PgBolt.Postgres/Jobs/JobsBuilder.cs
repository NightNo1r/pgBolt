using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PgBolt.Postgres.Client;

namespace PgBolt.Postgres.Jobs;

internal sealed class JobsBuilder(IServiceCollection? services, JobRegistry registry, PgBoltOptions? options = null) : IPgBoltJobsBuilder
{
    public IPgBoltJobsBuilder AddExecutor<TArgs, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob>(
        JobDescriptor descriptor, JsonTypeInfo<TArgs> argsTypeInfo)
        where TJob : class, IJob<TArgs>
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        ArgumentNullException.ThrowIfNull(argsTypeInfo);

        var resolvedTypeInfo = JobMetadataAccess.ResolveTypeInfo(argsTypeInfo, options?.JsonSerializerOptions);
        if (registry.TryAdd(new JobExecutorRegistration(descriptor, typeof(TArgs), typeof(TJob), resolvedTypeInfo, Invoke)))
        {
            services?.TryAddScoped<TJob>();
        }

        // Pass the original source-generated type info so one host's custom JsonSerializerOptions never pollutes global metadata.
        JobMetadataRegistry.Register(descriptor, argsTypeInfo);
        return this;

        Task Invoke(IServiceProvider sp, ReadOnlyMemory<byte> args, JobContext context, CancellationToken ct)
        {
            var persistedType = string.IsNullOrEmpty(context.JobName) ? descriptor.Name : context.JobName;
            TArgs value;
            try
            {
                var payload = ApplyUpcasters(sp, persistedType, args);
                value = JsonSerializer.Deserialize(payload.Span, resolvedTypeInfo)
                        ?? throw new JobArgumentsException($"Arguments of job '{persistedType}' deserialized to null.");
            }
            catch (Exception e) when (e is JsonException or NotSupportedException)
            {
                // Часть 3 §5.1 п. 6: ошибка аргументов — окончательный Failed, а не retry. Исключения самого
                // исполнителя сюда не попадают: он вызывается вне try.
                throw new JobArgumentsException($"Arguments of job '{persistedType}' cannot be deserialized: {e.Message}", e);
            }

            var job = services is not null
                ? sp.GetRequiredService<TJob>()
                : sp.GetService<TJob>() ?? (TJob)GetFactory<TJob>()(sp, null);
            return job.ExecuteAsync(value, context, ct);
        }
    }

    private static class FactoryCache<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob>
        where TJob : class
    {
        public static readonly ObjectFactory Instance = ActivatorUtilities.CreateFactory(typeof(TJob), Type.EmptyTypes);
    }

    private static ObjectFactory GetFactory<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob>()
        where TJob : class => FactoryCache<TJob>.Instance;

    private static ReadOnlyMemory<byte> ApplyUpcasters(IServiceProvider sp, string jobName, ReadOnlyMemory<byte> args)
    {
        var resolved = sp.GetServices<IJobArgsUpcaster>();
        if (resolved is IJobArgsUpcaster[] arr)
        {
            if (arr.Length == 0)
            {
                return args;
            }

            var current = args;
            for (var i = 0; i < arr.Length; i++)
            {
                if (arr[i].CanUpcast(jobName))
                {
                    current = arr[i].Upcast(jobName, current);
                }
            }

            return current;
        }

        var result = args;
        foreach (var upcaster in resolved)
        {
            if (upcaster.CanUpcast(jobName))
            {
                result = upcaster.Upcast(jobName, result);
            }
        }

        return result;
    }
}
