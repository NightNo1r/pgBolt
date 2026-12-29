using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using PgBolt.Postgres.Jobs;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Filter pipeline (§3.6): executes in list order (global filters first), outer-most first. Filter instances are
/// resolved from the job's DI scope (registered as scoped during setup, so no reflection activation occurs here).
/// The cursor and its <c>next</c> delegates are reused via a bounded lock-free pool.
/// </summary>
internal sealed class FilterPipeline
{
    private static readonly int MaxPoolSize = Math.Max(4, Environment.ProcessorCount * 4);

    private readonly Type[] _filterTypes;
    private readonly int[] _declaredOrders;
    private readonly bool _hasOrdered;
    private readonly ConcurrentQueue<FilterCursor> _pool = new();
    private readonly ConcurrentDictionary<JobExecutorRegistration, FilterPipeline> _byJob = new(ReferenceEqualityComparer.Instance);
    private FilterCursor? _fastSlot;
    private int _poolCount;

    public FilterPipeline(IReadOnlyList<Type> filterTypes)
        : this(filterTypes, declaredOrders: null)
    {
    }

    private FilterPipeline(IReadOnlyList<Type> filterTypes, int[]? declaredOrders)
    {
        if (filterTypes.Count == 0)
        {
            _filterTypes = [];
            _declaredOrders = [];
            return;
        }
        _filterTypes = [.. filterTypes];
        _declaredOrders = declaredOrders ?? new int[_filterTypes.Length];
        for (var i = 0; i < _filterTypes.Length; i++)
        {
            if (typeof(IOrderedJobFilter).IsAssignableFrom(_filterTypes[i]))
            {
                _hasOrdered = true;
                break;
            }
        }
    }

    public bool HasFilters => _filterTypes.Length > 0;

    /// <summary>Returns a pipeline for the given job type, incorporating <see cref="JobFilterAttribute"/> and ordering.</summary>
    public FilterPipeline ForJob(JobExecutorRegistration registration)
    {
        if (_byJob.TryGetValue(registration, out var cached))
        {
            return cached;
        }

        return _byJob.GetOrAdd(registration, static (reg, self) => self.BuildForJob(reg), this);
    }

    private FilterPipeline BuildForJob(JobExecutorRegistration registration)
    {
        var attrs = registration.JobType.GetCustomAttributes(typeof(JobFilterAttribute), inherit: true);
        if (attrs.Length == 0)
        {
            return this;
        }

        var entries = new List<(Type Type, int Order, int Sequence)>(_filterTypes.Length + attrs.Length);
        var seq = 0;
        for (var i = 0; i < _filterTypes.Length; i++)
        {
            entries.Add((_filterTypes[i], _declaredOrders[i], seq++));
        }
        foreach (JobFilterAttribute attr in attrs)
        {
            entries.Add((attr.FilterType, attr.Order, seq++));
        }

        entries.Sort(static (a, b) =>
        {
            var byOrder = a.Order.CompareTo(b.Order);
            return byOrder != 0 ? byOrder : a.Sequence.CompareTo(b.Sequence);
        });

        var orderedTypes = new Type[entries.Count];
        var orderedValues = new int[entries.Count];
        for (var i = 0; i < entries.Count; i++)
        {
            orderedTypes[i] = entries[i].Type;
            orderedValues[i] = entries[i].Order;
        }

        return new FilterPipeline(orderedTypes, orderedValues);
    }

    public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate terminal)
    {
        if (_filterTypes.Length == 0)
        {
            return terminal();
        }

        var cursor = Rent();
        cursor.Set(context, terminal);
        return RunCursor(cursor);
    }

    internal ValueTask InvokeAsync(
        JobExecutingContext context,
        JobExecutorRegistration registration,
        Func<JobExecutingContext, JobExecutorRegistration, ValueTask> terminal)
    {
        if (_filterTypes.Length == 0)
        {
            return terminal(context, registration);
        }

        var cursor = Rent();
        cursor.Set(context, registration, terminal);
        return RunCursor(cursor);
    }

    private ValueTask RunCursor(FilterCursor cursor)
    {
        // Drop the cursor on synchronous failure: an inner async next() may still be in flight.
        var task = cursor.Start();
        if (task.IsCompletedSuccessfully && !cursor.HadAsyncInner)
        {
            Return(cursor);
            return task;
        }

        return task.IsCompleted ? task : AwaitAndReturn(cursor, task);
    }

    private async ValueTask AwaitAndReturn(FilterCursor cursor, ValueTask task)
    {
        // On exception or cancellation do not return the cursor to the pool: a detached async next() may still run.
        await task.ConfigureAwait(false);
        Return(cursor);
    }

    private FilterCursor Rent()
    {
        var cursor = Interlocked.Exchange(ref _fastSlot, null);
        if (cursor is not null)
        {
            return cursor;
        }

        if (_pool.TryDequeue(out cursor))
        {
            Interlocked.Decrement(ref _poolCount);
            return cursor;
        }

        return new FilterCursor(_filterTypes, _declaredOrders, _hasOrdered);
    }

    private void Return(FilterCursor cursor)
    {
        cursor.Reset();
        if (Interlocked.CompareExchange(ref _fastSlot, cursor, null) is null)
        {
            return;
        }

        if (Interlocked.Increment(ref _poolCount) <= MaxPoolSize)
        {
            _pool.Enqueue(cursor);
            return;
        }

        Interlocked.Decrement(ref _poolCount);
    }

    /// <summary>
    /// Pre-linked array of <c>next</c> delegates for the pipeline length, avoiding per-level closure allocations.
    /// Supports both static and <see cref="IOrderedJobFilter"/> pipelines without per-job allocations.
    /// Owned exclusively by a single invocation until its <see cref="ValueTask"/> completes.
    /// </summary>
    private sealed class FilterCursor
    {
        private readonly Type[] _filterTypes;
        private readonly int[] _declaredOrders;
        private readonly JobExecutionDelegate[] _nextDelegates;
        private readonly IJobFilter[]? _orderedFilters;
        private readonly int[]? _orders;
        private readonly int[]? _sequences;
        private JobExecutingContext? _context;
        private JobExecutionDelegate? _terminal;
        private JobExecutorRegistration? _registration;
        private Func<JobExecutingContext, JobExecutorRegistration, ValueTask>? _registrationTerminal;
        private bool _hadAsyncInner;

        public bool HadAsyncInner => _hadAsyncInner;

        public FilterCursor(Type[] filterTypes, int[] declaredOrders, bool hasOrdered)
        {
            _filterTypes = filterTypes;
            _declaredOrders = declaredOrders;
            _nextDelegates = new JobExecutionDelegate[filterTypes.Length];
            if (hasOrdered)
            {
                _orderedFilters = new IJobFilter[filterTypes.Length];
                _orders = new int[filterTypes.Length];
                _sequences = new int[filterTypes.Length];
                for (var i = 0; i < filterTypes.Length - 1; i++)
                {
                    var nextIndex = i + 1;
                    _nextDelegates[i] = () => InvokeOrderedAt(nextIndex);
                }
            }
            else
            {
                for (var i = 0; i < filterTypes.Length - 1; i++)
                {
                    var nextIndex = i + 1;
                    _nextDelegates[i] = () => InvokeAt(nextIndex);
                }
            }

            _nextDelegates[filterTypes.Length - 1] = InvokeTerminal;
        }

        public void Set(JobExecutingContext context, JobExecutionDelegate terminal)
        {
            _context = context;
            _terminal = terminal;
        }

        public void Set(
            JobExecutingContext context,
            JobExecutorRegistration registration,
            Func<JobExecutingContext, JobExecutorRegistration, ValueTask> terminal)
        {
            _context = context;
            _registration = registration;
            _registrationTerminal = terminal;
        }

        public void Reset()
        {
            _context = null;
            _terminal = null;
            _registration = null;
            _registrationTerminal = null;
            _hadAsyncInner = false;
            if (_orderedFilters is not null)
            {
                Array.Clear(_orderedFilters);
            }
        }

        public ValueTask Start()
        {
            if (_orderedFilters is null)
            {
                return InvokeAt(0);
            }

            var context = _context!;
            var filters = _orderedFilters;
            var orders = _orders!;
            var sequences = _sequences!;
            var count = _filterTypes.Length;
            for (var i = 0; i < count; i++)
            {
                var filter = (IJobFilter)context.Services.GetRequiredService(_filterTypes[i]);
                filters[i] = filter;
                orders[i] = filter is IOrderedJobFilter ordered ? ordered.Order : _declaredOrders[i];
                sequences[i] = i;
            }

            // Stable insertion sort by (Order, Sequence) avoids closure/array allocations on small filter counts.
            for (var i = 1; i < count; i++)
            {
                var keyFilter = filters[i];
                var keyOrder = orders[i];
                var keySeq = sequences[i];
                var j = i - 1;
                while (j >= 0 && (orders[j] > keyOrder || (orders[j] == keyOrder && sequences[j] > keySeq)))
                {
                    filters[j + 1] = filters[j];
                    orders[j + 1] = orders[j];
                    sequences[j + 1] = sequences[j];
                    j--;
                }
                filters[j + 1] = keyFilter;
                orders[j + 1] = keyOrder;
                sequences[j + 1] = keySeq;
            }

            return InvokeOrderedAt(0);
        }

        private ValueTask InvokeAt(int index)
        {
            var context = _context!;
            var filter = (IJobFilter)context.Services.GetRequiredService(_filterTypes[index]);
            var task = filter.InvokeAsync(context, _nextDelegates[index]);
            if (index > 0 && !task.IsCompleted)
            {
                _hadAsyncInner = true;
            }
            return task;
        }

        private ValueTask InvokeOrderedAt(int index)
        {
            var task = _orderedFilters![index].InvokeAsync(_context!, _nextDelegates[index]);
            if (index > 0 && !task.IsCompleted)
            {
                _hadAsyncInner = true;
            }
            return task;
        }

        private ValueTask InvokeTerminal()
        {
            var task = _terminal is not null
                ? _terminal()
                : _registrationTerminal!(_context!, _registration!);
            if (!task.IsCompleted)
            {
                _hadAsyncInner = true;
            }
            return task;
        }
    }
}
