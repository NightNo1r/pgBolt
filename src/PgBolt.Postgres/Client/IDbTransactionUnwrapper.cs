using System.Data.Common;
using Npgsql;

namespace PgBolt.Postgres.Client;

/// <summary>
/// Unwraps a wrapper <see cref="DbTransaction"/> (for example, an EF Core or instrumentation decorator) to its underlying
/// <see cref="NpgsqlTransaction"/> for transactional enqueue and workflow submission.
/// </summary>
public interface IDbTransactionUnwrapper
{
    /// <summary>Extracts the underlying <see cref="NpgsqlTransaction"/>, or returns <see langword="null"/> if unsupported.</summary>
    /// <param name="transaction">Caller-supplied transaction.</param>
    /// <returns>The underlying <see cref="NpgsqlTransaction"/>, or <see langword="null"/>.</returns>
    NpgsqlTransaction? Unwrap(DbTransaction transaction);
}

internal sealed class DefaultDbTransactionUnwrapper : IDbTransactionUnwrapper
{
    public static readonly DefaultDbTransactionUnwrapper Instance = new();

    public NpgsqlTransaction? Unwrap(DbTransaction transaction) => transaction as NpgsqlTransaction;
}
