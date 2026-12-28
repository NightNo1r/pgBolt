namespace PgBolt;

/// <summary>
/// The After parent never existed, has the wrong kind (job or batch), or was removed by retention. Graph writes have been rolled back.
/// </summary>
/// <param name="parentId">Identifier of the missing or mismatched parent node.</param>
public sealed class ParentNotFoundException(Guid parentId)
    : InvalidOperationException($"Workflow parent {parentId} does not exist: it was never created, is of the other kind (job vs batch) " +
                                "or was removed by retention. Nothing of the workflow was written.")
{
    /// <summary>Identifier of the missing or mismatched parent node.</summary>
    public Guid ParentId { get; } = parentId;
}

/// <summary>
/// An active job holds a workflow step's unique key. ExistingId identifies it unless it has already finished. Graph writes have been rolled
/// back.
/// </summary>
/// <param name="uniqueKey">Conflicting unique key requested by the workflow step.</param>
/// <param name="existingId">Identifier of the existing active job, or null if it finished concurrently.</param>
public sealed class UniqueKeyConflictException(string uniqueKey, JobId? existingId)
    : InvalidOperationException($"Unique key '{uniqueKey}' is held by active job {existingId?.ToString() ?? "(already finished)"}; " +
                                "nothing of the workflow was written.")
{
    /// <summary>Conflicting unique key requested by the workflow step.</summary>
    public string UniqueKey { get; } = uniqueKey;

    /// <summary>Identifier of the existing active job holding the key, or null if it already finished.</summary>
    public JobId? ExistingId { get; } = existingId;
}
