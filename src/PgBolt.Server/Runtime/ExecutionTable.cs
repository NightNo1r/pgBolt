using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace PgBolt.Server.Runtime;

/// <summary>Server execution table keyed by lease_id (§6.2): the same job re-claimed twice yields two distinct entries.</summary>
internal sealed class ExecutionTable
{
    private readonly ConcurrentDictionary<Guid, Execution> _byLease = new();

    public int Count => _byLease.Count;

    /// <exception cref="InvalidOperationException">An entry with the same lease_id already exists.</exception>
    public void Add(Execution execution)
    {
        ArgumentNullException.ThrowIfNull(execution);
        if (!_byLease.TryAdd(execution.Lease.LeaseId, execution))
            throw new InvalidOperationException($"Lease {execution.Lease.LeaseId} is already registered.");
    }

    /// <summary>Removes this exact entry (not another entry with the same lease_id).</summary>
    public bool Remove(Execution execution)
    {
        ArgumentNullException.ThrowIfNull(execution);
        return _byLease.TryRemove(new KeyValuePair<Guid, Execution>(execution.Lease.LeaseId, execution));
    }

    public bool TryGet(Guid leaseId, [MaybeNullWhen(false)] out Execution execution) =>
        _byLease.TryGetValue(leaseId, out execution);

    /// <summary>
    /// All entries (including <see cref="ExecutionState.Removed"/>) without copying or locking: enumerating
    /// ConcurrentDictionary takes no bucket locks, unlike Count/Values which acquire all locks and stall Add/Remove.
    /// Entries present for the entire enumeration are seen; concurrent Add/Remove may or may not be visible.
    /// </summary>
    public ExecutionEnumerable Entries() => new(_byLease);

    /// <summary>Snapshot of entries excluding <see cref="ExecutionState.Removed"/> without locking on <c>Count</c>.</summary>
    public IReadOnlyList<Execution> Snapshot() => Snapshot(capacityHint: 0);

    /// <summary>Snapshot of entries excluding <see cref="ExecutionState.Removed"/> using the given capacity hint.</summary>
    public IReadOnlyList<Execution> Snapshot(int capacityHint)
    {
        var result = capacityHint > 0 ? new List<Execution>(capacityHint) : [];
        foreach (var (_, execution) in _byLease)
        {
            if (execution.State != ExecutionState.Removed)
            {
                result.Add(execution);
            }
        }
        return result;
    }

    internal readonly struct ExecutionEnumerable(ConcurrentDictionary<Guid, Execution> byLease) : IEnumerable<Execution>
    {
        public ExecutionEnumerator GetEnumerator() => new(byLease.GetEnumerator());

        IEnumerator<Execution> IEnumerable<Execution>.GetEnumerator() => GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    internal struct ExecutionEnumerator(IEnumerator<KeyValuePair<Guid, Execution>> inner) : IEnumerator<Execution>
    {
        public Execution Current { get; private set; } = null!;

        object IEnumerator.Current => Current;

        public bool MoveNext()
        {
            if (!inner.MoveNext())
            {
                return false;
            }
            Current = inner.Current.Value;
            return true;
        }

        public void Reset() => inner.Reset();

        public void Dispose() => inner.Dispose();
    }
}
