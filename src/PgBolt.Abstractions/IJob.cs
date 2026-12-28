namespace PgBolt;

/// <summary>Handler contract for executing background jobs carrying arguments of type <typeparamref name="TArgs"/>.</summary>
/// <typeparam name="TArgs">Job arguments contract type decorated with <see cref="JobAttribute"/>.</typeparam>
public interface IJob<in TArgs>
{
    /// <summary>Executes a single attempt of the job.</summary>
    /// <param name="args">Deserialized job arguments.</param>
    /// <param name="context">Execution metadata and runtime callbacks.</param>
    /// <param name="cancellationToken">Token signalled on shutdown, timeout, lease loss, or explicit cancellation.</param>
    /// <returns>A task representing the asynchronous execution.</returns>
    Task ExecuteAsync(TArgs args, JobContext context, CancellationToken cancellationToken);
}
