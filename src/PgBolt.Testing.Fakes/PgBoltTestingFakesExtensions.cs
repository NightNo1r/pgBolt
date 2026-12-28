using System.Text.Json;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PgBolt;
using PgBolt.Testing.Fakes;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Service registration extensions for <c>PgBolt.Testing.Fakes</c>.</summary>
public static class PgBoltTestingFakesExtensions
{
    /// <summary>
    /// Registers singleton in-memory fakes for <see cref="IJobClient"/>, <see cref="IRecurringJobManager"/>, and
    /// <see cref="IQueueSettingsManager"/> as both concrete types and interfaces.
    /// </summary>
    /// <param name="services">The service collection to register fakes into.</param>
    /// <returns>The same <paramref name="services"/> instance for chaining.</returns>
    public static IServiceCollection AddPgBoltFakes(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton(sp => new FakeJobClient(
            sp.GetService<TimeProvider>(),
            enqueueFilters: sp.GetServices<IEnqueueFilter>()));
        services.TryAddSingleton<IJobClient>(sp => sp.GetRequiredService<FakeJobClient>());

        services.TryAddSingleton(sp => new FakeRecurringJobManager(sp.GetService<TimeProvider>()));
        services.TryAddSingleton<IRecurringJobManager>(sp => sp.GetRequiredService<FakeRecurringJobManager>());

        services.TryAddSingleton(sp => new FakeQueueSettingsManager(sp.GetService<TimeProvider>()));
        services.TryAddSingleton<IQueueSettingsManager>(sp => sp.GetRequiredService<FakeQueueSettingsManager>());

        return services;
    }

    /// <summary>
    /// Registers keyed singleton in-memory fakes for <see cref="IJobClient"/>, <see cref="IRecurringJobManager"/>, and
    /// <see cref="IQueueSettingsManager"/> as both concrete types and interfaces under <paramref name="serviceKey"/>.
    /// </summary>
    /// <param name="services">The service collection to register keyed fakes into.</param>
    /// <param name="serviceKey">DI service key isolating this fake instance set.</param>
    /// <param name="time">Optional clock source; falls back to the unkeyed <see cref="TimeProvider"/> service when null.</param>
    /// <param name="jsonOptions">Optional JSON serializer options overriding static job metadata.</param>
    /// <param name="enqueueFilters">Optional enqueue filters; falls back to keyed <see cref="IEnqueueFilter"/> services for <paramref name="serviceKey"/> when null.</param>
    /// <returns>The same <paramref name="services"/> instance for chaining.</returns>
    public static IServiceCollection AddKeyedPgBoltFakes(
        this IServiceCollection services,
        object serviceKey,
        TimeProvider? time = null,
        JsonSerializerOptions? jsonOptions = null,
        IEnumerable<IEnqueueFilter>? enqueueFilters = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(serviceKey);

        var filters = enqueueFilters?.ToArray();

        services.TryAddKeyedSingleton(serviceKey, (sp, key) => new FakeJobClient(
            time ?? sp.GetService<TimeProvider>(),
            jsonOptions,
            enqueueFilters: filters ?? sp.GetKeyedServices<IEnqueueFilter>(key)));
        services.TryAddKeyedSingleton<IJobClient>(serviceKey, (sp, key) => sp.GetRequiredKeyedService<FakeJobClient>(key));

        services.TryAddKeyedSingleton(serviceKey, (sp, _) => new FakeRecurringJobManager(
            time ?? sp.GetService<TimeProvider>(),
            jsonOptions));
        services.TryAddKeyedSingleton<IRecurringJobManager>(serviceKey, (sp, key) => sp.GetRequiredKeyedService<FakeRecurringJobManager>(key));

        services.TryAddKeyedSingleton(serviceKey, (sp, _) => new FakeQueueSettingsManager(
            time ?? sp.GetService<TimeProvider>()));
        services.TryAddKeyedSingleton<IQueueSettingsManager>(serviceKey, (sp, key) => sp.GetRequiredKeyedService<FakeQueueSettingsManager>(key));

        return services;
    }
}
