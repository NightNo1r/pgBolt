using PgBolt.Postgres.Storage;

namespace PgBolt.Server.Runtime;

/// <summary>Fetch strategy for a queue. <c>LimitReached</c> means the queue's cluster-wide limit is exhausted.</summary>
internal interface IFetchStrategy
{
    Task<LimitedDequeueResult> FetchAsync(string queue, int max, CancellationToken ct);
}

/// <summary>
/// Fetches through PgBoltStore.DequeueAsync. Paused queues short-circuit without hitting PostgreSQL. Queues with a
/// cluster concurrency limit or cluster rate limit use DequeueLimitedAsync. Each call reads the snapshot so settings
/// changes apply on the next fetch.
/// </summary>
internal sealed class DequeueFetchStrategy(IServerStore store, Guid serverId, TimeSpan lease, Func<QueueSettingsSnapshot> settings) : IFetchStrategy
{
    private static readonly Task<LimitedDequeueResult> PausedResult =
        Task.FromResult(new LimitedDequeueResult([], LimitReached: true));

    public Task<LimitedDequeueResult> FetchAsync(string queue, int max, CancellationToken ct)
    {
        var snapshot = settings();
        if (snapshot.IsPaused(queue))
        {
            return PausedResult;
        }

        var rateLimit = snapshot.GetClusterRateLimit(queue);
        if (snapshot.Limits.ContainsKey(queue) || rateLimit is not null)
        {
            return rateLimit is not null
                ? store.DequeueLimitedAsync(queue, max, serverId, lease, ct, rateLimit)
                : store.DequeueLimitedAsync(queue, max, serverId, lease, ct);
        }

        return FetchUnlimitedAsync(queue, max, ct);
    }

    private async Task<LimitedDequeueResult> FetchUnlimitedAsync(string queue, int max, CancellationToken ct) =>
        new(await store.DequeueAsync(queue, max, serverId, lease, ct), LimitReached: false);
}
