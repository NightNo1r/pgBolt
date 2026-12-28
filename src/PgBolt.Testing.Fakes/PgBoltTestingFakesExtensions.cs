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
}
