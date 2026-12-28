using System.Collections;
using System.Collections.Frozen;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Shared-pool distribution strategy used internally by <see cref="SlotAllocator"/>.
/// Call order per dispatcher iteration: <see cref="BeginPlan"/> → <see cref="Next"/> → dequeue → <see cref="OnTaken"/>
/// for each acquired slot → <see cref="Next"/> → … → null. A plan may stop without a final <see cref="Next"/> (shutdown
/// or dequeue error). All calls execute under the allocator's lock.
/// </summary>
internal interface ISharedPoolDistribution
{
    /// <summary>
    /// Plan boundary called before the first <see cref="Next"/> (including empty plans) with the same candidate flags
    /// (isDue evaluated once, no queue yielded yet).
    /// </summary>
    void BeginPlan(ReadOnlySpan<bool> candidate);

    /// <summary>Returns the next entry of the fetch plan.</summary>
    /// <param name="candidate">True if the queue has not yet been yielded in this plan and its nextPoll is due.</param>
    /// <param name="available">min(free reserved slots + freeShared, MaxConcurrency − inUse), >= 0.</param>
    /// <param name="freeReserved">Free reserved slots for each queue.</param>
    /// <param name="freeShared">
    /// Remaining shared pool budget for this plan: free shared slots at plan start minus shared slots taken during the
    /// plan; slots freed mid-plan are excluded.
    /// </param>
    /// <returns>
    /// Queue index and n >= 1; null when the plan is exhausted. Returning null is valid only when no candidate has
    /// available >= 1 (otherwise SlotAllocator throws InvalidOperationException).
    /// </returns>
    (int Queue, int N)? Next(ReadOnlySpan<bool> candidate, ReadOnlySpan<int> available,
                             ReadOnlySpan<int> freeReserved, int freeShared);

    /// <summary>Called when <see cref="SlotAllocator.Take"/> acquires a slot; fromReserved mirrors the return value.</summary>
    void OnTaken(int queue, bool fromReserved);
}

/// <summary>Strict declaration order: the first candidate with a free slot receives everything available to it.</summary>
internal sealed class StrictOrderDistribution : ISharedPoolDistribution
{
    public void BeginPlan(ReadOnlySpan<bool> candidate) { }

    public void OnTaken(int queue, bool fromReserved) { }

    public (int Queue, int N)? Next(ReadOnlySpan<bool> candidate, ReadOnlySpan<int> available,
                                    ReadOnlySpan<int> freeReserved, int freeShared)
    {
        for (var i = 0; i < candidate.Length; i++)
        {
            if (!candidate[i])
            {
                continue;
            }
            var n = available[i];
            if (n >= 1)
            {
                return (i, n);
            }
        }
        return null;
    }
}

/// <summary>
/// Thread-safe slot counters and fetch plan builder for a virtual server. Reserved slots belong exclusively to their
/// queue; the shared pool holds Workers slots; MaxConcurrency caps a queue's total usage. Shared-pool ordering and shares
/// are governed by <see cref="ISharedPoolDistribution"/>: strict declaration order when unweighted, or
/// <see cref="WeightedDistribution"/> when at least one queue has a weight (unweighted queues default to weight 1).
/// </summary>
internal sealed class SlotAllocator
{
    private readonly Lock _lock = new();
    private readonly int _workers;
    private readonly Func<FrozenDictionary<string, int>>? _weights;
    private readonly QueueSlots[] _order;
    private readonly Dictionary<string, QueueSlots> _queues;
    private readonly bool[] _planned;
    private readonly bool[] _candidates;
    private readonly int[] _available;
    private readonly int[] _freeReserved;
    private ISharedPoolDistribution _distribution;
    private FrozenDictionary<string, int>? _appliedSnapshot;
    private int[] _appliedVector;
    private int _sharedInUse;
    /// <summary>
    /// Shared pool budget remaining in the current plan: free shared slots at plan start minus shared slots taken since;
    /// unread outside a plan. Always &lt;= FreeShared during a plan because Take decrements both and Release increments only FreeShared.
    /// </summary>
    private int _planBudget;

    /// <param name="workers">Number of shared worker slots.</param>
    /// <param name="queues">Queue declarations in priority order.</param>
    /// <param name="weights">Current queue weights (ordinal); read under lock at plan start and must be cheap.</param>
    public SlotAllocator(int workers, IReadOnlyList<QueueOptions> queues, Func<FrozenDictionary<string, int>>? weights = null)
        : this(workers, queues, new StrictOrderDistribution())
    {
        _weights = weights;
    }

    /// <summary>Fixed distribution strategy; weights are ignored.</summary>
    internal SlotAllocator(int workers, IReadOnlyList<QueueOptions> queues, ISharedPoolDistribution distribution)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(workers);
        ArgumentNullException.ThrowIfNull(queues);
        ArgumentNullException.ThrowIfNull(distribution);
        _workers = workers;
        _distribution = distribution;
        _order = [.. queues.Select((q, i) => new QueueSlots(i, q.Name, q.Reserved, q.MaxConcurrency))];
        _queues = new Dictionary<string, QueueSlots>(_order.Length, StringComparer.Ordinal);
        foreach (var slots in _order)
            _queues.Add(slots.Name, slots);
        _planned = new bool[_order.Length];
        _candidates = new bool[_order.Length];
        _available = new int[_order.Length];
        _freeReserved = new int[_order.Length];
        _appliedVector = new int[_order.Length];
    }

    /// <summary>Current distribution strategy (for tests).</summary>
    internal ISharedPoolDistribution Distribution
    {
        get
        {
            lock (_lock)
                return _distribution;
        }
    }

    /// <summary>
    /// Lazy fetch plan [(queue, n)] for one iteration: each entry is computed on MoveNext after Take calls for the
    /// previous entry, so unused shared slots flow to subsequent queues in the same iteration.
    /// </summary>
    /// <param name="isDue">True when the queue's nextPoll is due; invoked under lock and must be cheap.</param>
    public PlanEnumerable Plan(Func<string, bool> isDue)
    {
        ArgumentNullException.ThrowIfNull(isDue);
        return new PlanEnumerable(this, isDue, byIndex: null);
    }

    /// <summary>Variant of <see cref="Plan(Func{string, bool})"/> taking a predicate over declaration index.</summary>
    public PlanEnumerable PlanByIndex(Func<int, bool> isDue)
    {
        ArgumentNullException.ThrowIfNull(isDue);
        return new PlanEnumerable(this, byName: null, isDue);
    }

    /// <summary>Returns the minimum nextPoll among queues with a free slot in a single lock acquisition; false if none.</summary>
    public bool TryGetNextPoll(ReadOnlySpan<long> nextPolls, out long minNextPoll)
    {
        lock (_lock)
        {
            var freeShared = FreeShared;
            var found = false;
            var min = 0L;
            for (var i = 0; i < _order.Length; i++)
            {
                if (AvailableCore(_order[i], freeShared) < 1)
                {
                    continue;
                }
                var poll = nextPolls[i];
                if (!found || poll < min)
                {
                    min = poll;
                    found = true;
                }
            }
            minNextPoll = min;
            return found;
        }
    }

    /// <summary>min(free reserved slots + free shared slots, MaxConcurrency − inUse), >= 0.</summary>
    public int Available(string queue)
    {
        lock (_lock)
            return AvailableCore(Get(queue), FreeShared);
    }

    /// <summary>Acquires one slot: reserved first, then shared.</summary>
    /// <returns>True if taken from reserved slots, false if taken from the shared pool.</returns>
    /// <exception cref="InvalidOperationException">No free slot is available for the queue.</exception>
    public bool Take(string queue)
    {
        lock (_lock)
        {
            var slots = Get(queue);
            if (AvailableCore(slots, FreeShared) == 0)
                throw new InvalidOperationException($"No free slot for queue '{queue}'.");
            var fromReserved = slots.ReservedInUse < slots.Reserved;
            if (fromReserved)
                slots.ReservedInUse++;
            else
            {
                slots.SharedInUse++;
                _sharedInUse++;
                _planBudget--;
            }
            _distribution.OnTaken(slots.Index, fromReserved);
            return fromReserved;
        }
    }

    /// <summary>Releases a slot of the same kind returned by <see cref="Take"/>.</summary>
    public void Release(string queue, bool fromReserved)
    {
        lock (_lock)
        {
            var slots = Get(queue);
            if (fromReserved)
            {
                if (slots.ReservedInUse == 0)
                    throw new InvalidOperationException($"No reserved slot of queue '{queue}' is taken.");
                slots.ReservedInUse--;
            }
            else
            {
                if (slots.SharedInUse == 0)
                    throw new InvalidOperationException($"No shared slot of queue '{queue}' is taken.");
                slots.SharedInUse--;
                _sharedInUse--;
            }
        }
    }

    /// <summary>Slots currently in use for the queue (reserved + shared).</summary>
    public int InUse(string queue)
    {
        lock (_lock)
        {
            var slots = Get(queue);
            return slots.ReservedInUse + slots.SharedInUse;
        }
    }

    private (int Queue, int N)? NextEntry(Func<string, bool>? byName, Func<int, bool>? byIndex, bool beginPlan)
    {
        lock (_lock)
        {
            if (beginPlan)
            {
                Array.Clear(_planned);
            }
            for (var i = 0; i < _order.Length; i++)
            {
                _candidates[i] = !_planned[i] && (byIndex is not null ? byIndex(i) : byName!(_order[i].Name));
            }
            if (beginPlan)
            {
                ApplyWeights();
                _planBudget = FreeShared;
                _distribution.BeginPlan(_candidates);
            }
            var freeShared = Math.Max(_planBudget, 0);
            for (var i = 0; i < _order.Length; i++)
            {
                var slots = _order[i];
                _available[i] = AvailableCore(slots, freeShared);
                _freeReserved[i] = slots.Reserved - slots.ReservedInUse;
            }
            var next = _distribution.Next(_candidates, _available, _freeReserved, freeShared);
            if (next is not { } entry)
            {
                for (var i = 0; i < _order.Length; i++)
                {
                    if (_candidates[i] && _available[i] >= 1)
                    {
                        throw new InvalidOperationException(
                            $"Shared pool distribution ended the plan while queue '{_order[i].Name}' is due and has free slots.");
                    }
                }
                return null;
            }
            if (entry.Queue < 0 || entry.Queue >= _order.Length || !_candidates[entry.Queue]
                || entry.N < 1 || entry.N > _available[entry.Queue])
            {
                throw new InvalidOperationException(
                    $"Shared pool distribution returned an invalid plan entry ({entry.Queue}, {entry.N}).");
            }
            _planned[entry.Queue] = true;
            return entry;
        }
    }

    private void ApplyWeights()
    {
        if (_weights?.Invoke() is not { } snapshot || ReferenceEquals(snapshot, _appliedSnapshot))
            return;
        _appliedSnapshot = snapshot;
        int[] vector = [.. _order.Select(q => snapshot.GetValueOrDefault(q.Name))];
        if (vector.AsSpan().SequenceEqual(_appliedVector))
            return;
        _appliedVector = vector;
        _distribution = vector.All(w => w == 0)
            ? new StrictOrderDistribution()
            : new WeightedDistribution([.. vector.Select(w => w == 0 ? 1 : w)]);
    }

    private int FreeShared => _workers - _sharedInUse;

    private int AvailableCore(QueueSlots slots, int freeShared)
    {
        var free = slots.Reserved - slots.ReservedInUse + freeShared;
        if (slots.MaxConcurrency is int max)
            free = Math.Min(free, max - slots.ReservedInUse - slots.SharedInUse);
        return Math.Max(0, free);
    }

    private QueueSlots Get(string queue) =>
        _queues.TryGetValue(queue, out var slots)
            ? slots
            : throw new ArgumentException($"Queue '{queue}' is not declared on this server.", nameof(queue));

    internal readonly struct PlanEnumerable(SlotAllocator owner, Func<string, bool>? byName, Func<int, bool>? byIndex)
        : IEnumerable<(string Queue, int N)>
    {
        public PlanEnumerator GetEnumerator() => new(owner, byName, byIndex);

        IEnumerator<(string Queue, int N)> IEnumerable<(string Queue, int N)>.GetEnumerator() => GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    internal struct PlanEnumerator(SlotAllocator owner, Func<string, bool>? byName, Func<int, bool>? byIndex)
        : IEnumerator<(string Queue, int N)>
    {
        private bool _started;
        private (string Queue, int N) _current;

        public (string Queue, int N) Current => _current;

        object IEnumerator.Current => _current;

        public bool MoveNext()
        {
            var begin = !_started;
            _started = true;
            if (owner.NextEntry(byName, byIndex, begin) is not { } entry)
            {
                return false;
            }
            _current = (owner._order[entry.Queue].Name, entry.N);
            return true;
        }

        public void Reset() => throw new NotSupportedException();

        public void Dispose() { }
    }

    private sealed class QueueSlots(int index, string name, int reserved, int? maxConcurrency)
    {
        public int Index { get; } = index;
        public string Name { get; } = name;
        public int Reserved { get; } = reserved;
        public int? MaxConcurrency { get; } = maxConcurrency;
        public int ReservedInUse { get; set; }
        public int SharedInUse { get; set; }
    }
}
