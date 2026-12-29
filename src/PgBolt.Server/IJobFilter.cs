using System.Diagnostics.CodeAnalysis;

namespace PgBolt.Server;

/// <summary>Invokes the next filter in the pipeline, or the job executor (§3.6).</summary>
public delegate ValueTask JobExecutionDelegate();

/// <summary>
/// An execution filter resolved from the job's DI scope (register it as scoped, §3.6). It can run code before or after <c>next</c>, catch or
/// replace an exception, or return without calling <c>next</c> to complete the job successfully. Exceptions thrown by a filter are treated as
/// job exceptions (§5.2).
/// </summary>
public interface IJobFilter
{
    /// <summary>Executes the filter around the next stage of the job execution pipeline.</summary>
    /// <param name="context">Execution context for the current job attempt.</param>
    /// <param name="next">Delegate invoking the next filter or the job executor.</param>
    /// <returns>A task representing the asynchronous filter invocation.</returns>
    ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next);
}

/// <summary>Specifies the execution order of a job filter (lower values run earlier).</summary>
public interface IOrderedJobFilter
{
    /// <summary>Order value controlling filter execution; lower values run earlier.</summary>
    int Order { get; }
}

/// <summary>Attaches a filter to a specific job executor class.</summary>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = true, Inherited = true)]
public sealed class JobFilterAttribute : Attribute
{
    /// <summary>Initializes the attribute with a job filter type.</summary>
    /// <param name="filterType">Type implementing <see cref="IJobFilter"/> with public constructors.</param>
    public JobFilterAttribute([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] Type filterType)
    {
        ArgumentNullException.ThrowIfNull(filterType);
        if (!typeof(IJobFilter).IsAssignableFrom(filterType))
        {
            throw new ArgumentException($"Filter type '{filterType.FullName}' must implement {nameof(IJobFilter)}.", nameof(filterType));
        }

        FilterType = filterType;
    }

    /// <summary>Registered <see cref="IJobFilter"/> type attached to the job executor.</summary>
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)]
    public Type FilterType { get; }

    /// <summary>Execution order relative to other filters; lower values run earlier.</summary>
    public int Order { get; set; }
}
