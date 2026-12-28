namespace PgBolt.Testing.Fakes;

/// <summary>Thread-safe, in-memory <see cref="IQueueSettingsManager"/> for unit-testing without PostgreSQL.</summary>
public sealed class FakeQueueSettingsManager : IQueueSettingsManager
{
    private const int MinWeight = 1;
    private const int MaxWeight = 1000;

    private readonly Lock _gate = new();
    private readonly TimeProvider _time;
    private readonly Dictionary<string, QueueSettings> _queues = new(StringComparer.Ordinal);

    public FakeQueueSettingsManager(TimeProvider? time = null)
    {
        _time = time ?? TimeProvider.System;
    }

    public ValueTask<IReadOnlyList<QueueSettings>> ListAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var keys = new List<string>(_queues.Keys);
            keys.Sort(StringComparer.Ordinal);
            var result = new QueueSettings[keys.Count];
            for (var i = 0; i < keys.Count; i++)
            {
                result[i] = _queues[keys[i]];
            }

            return ValueTask.FromResult<IReadOnlyList<QueueSettings>>(result);
        }
    }

    public ValueTask<QueueSettings?> GetAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_queues.GetValueOrDefault(queue));
        }
    }

    public ValueTask SetConcurrencyOverrideAsync(
        string queue,
        int? maxConcurrency,
        string? updatedBy = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        ct.ThrowIfCancellationRequested();

        if (maxConcurrency < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxConcurrency), maxConcurrency, "maxConcurrency must be null or >= 0.");
        }

        lock (_gate)
        {
            var current = GetOrCreateUnlocked(queue);
            _queues[queue] = current with
            {
                OverrideConcurrencySet = true,
                OverrideMaxConcurrency = maxConcurrency,
                OverrideConcurrencyUpdatedBy = updatedBy,
                OverrideConcurrencyUpdatedAt = _time.GetUtcNow(),
            };
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask ResetConcurrencyOverrideAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_queues.TryGetValue(queue, out var current))
            {
                return ValueTask.CompletedTask;
            }

            _queues[queue] = current with
            {
                OverrideConcurrencySet = false,
                OverrideMaxConcurrency = null,
                OverrideConcurrencyUpdatedBy = null,
                OverrideConcurrencyUpdatedAt = null,
            };
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask SetWeightOverrideAsync(
        string queue,
        int? weight,
        string? updatedBy = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        ct.ThrowIfCancellationRequested();

        if (weight is < MinWeight or > MaxWeight)
        {
            throw new ArgumentOutOfRangeException(nameof(weight), weight, $"weight must be null or in [{MinWeight}, {MaxWeight}].");
        }

        lock (_gate)
        {
            var current = GetOrCreateUnlocked(queue);
            _queues[queue] = current with
            {
                OverrideWeightSet = true,
                OverrideWeight = weight,
                OverrideWeightUpdatedBy = updatedBy,
                OverrideWeightUpdatedAt = _time.GetUtcNow(),
            };
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask ResetWeightOverrideAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_queues.TryGetValue(queue, out var current))
            {
                return ValueTask.CompletedTask;
            }

            _queues[queue] = current with
            {
                OverrideWeightSet = false,
                OverrideWeight = null,
                OverrideWeightUpdatedBy = null,
                OverrideWeightUpdatedAt = null,
            };
        }

        return ValueTask.CompletedTask;
    }

    public void InvalidateCache()
    {
    }

    /// <summary>Seeds or replaces queue settings (for example, code-first defaults).</summary>
    public void Seed(QueueSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentException.ThrowIfNullOrWhiteSpace(settings.Queue);
        lock (_gate)
        {
            _queues[settings.Queue] = settings;
        }
    }

    /// <summary>Removes all seeded and overridden queue settings.</summary>
    public void Clear()
    {
        lock (_gate)
        {
            _queues.Clear();
        }
    }

    private QueueSettings GetOrCreateUnlocked(string queue)
    {
        if (_queues.TryGetValue(queue, out var current))
        {
            return current;
        }

        return new QueueSettings(
            queue,
            DefaultMaxConcurrency: null,
            DefaultWeight: null,
            DefaultPublishedBy: null,
            OverrideConcurrencySet: false,
            OverrideMaxConcurrency: null,
            OverrideConcurrencyUpdatedBy: null,
            OverrideConcurrencyUpdatedAt: null,
            OverrideWeightSet: false,
            OverrideWeight: null,
            OverrideWeightUpdatedBy: null,
            OverrideWeightUpdatedAt: null);
    }
}
