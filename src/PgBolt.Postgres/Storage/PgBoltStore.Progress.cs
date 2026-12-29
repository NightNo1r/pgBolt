using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string UpdateProgressTemplate = """
        UPDATE {schema}.jobs
        SET progress = @progress, progress_message = @message
        WHERE id = @id
        """;

    private const string SaveCheckpointTemplate = """
        UPDATE {schema}.jobs
        SET checkpoint = @checkpoint
        WHERE id = @id
        """;

    private string UpdateProgressSql => field ??= Render(UpdateProgressTemplate);
    private string SaveCheckpointSql => field ??= Render(SaveCheckpointTemplate);

    /// <summary>
    /// Updates progress percentage and optional message on a job row. Both columns are non-indexed, preserving HOT updates on <c>jobs</c>.
    /// </summary>
    /// <param name="jobId">Identifier of the job to update.</param>
    /// <param name="percent">Completion percentage from 0 through 100.</param>
    /// <param name="message">Optional status message (sanitized and truncated to 512 characters).</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns><see langword="true"/> if the job row existed and was updated; otherwise <see langword="false"/>.</returns>
    public async Task<bool> UpdateProgressAsync(Guid jobId, int percent, string? message, CancellationToken ct)
    {
        if (percent is < 0 or > 100)
        {
            throw new ArgumentOutOfRangeException(nameof(percent), percent, "Progress percent must be between 0 and 100.");
        }

        var sanitized = TextSanitizer.SanitizeAndTruncate(message, 512);
        return await NonQueryAsync(
            UpdateProgressSql,
            (JobId: jobId, Percent: (short)percent, Message: sanitized),
            static (ps, s) =>
            {
                P.Add(ps, "id", s.JobId);
                P.Add(ps, "progress", s.Percent, NpgsqlDbType.Smallint);
                P.AddNullable(ps, "message", s.Message, NpgsqlDbType.Text);
            },
            ct) == 1;
    }

    /// <summary>
    /// Persists a JSON checkpoint payload on a job row. The <c>checkpoint</c> column is non-indexed, preserving HOT updates on <c>jobs</c>.
    /// </summary>
    /// <param name="jobId">Identifier of the job to update.</param>
    /// <param name="checkpointUtf8">UTF-8 encoded JSON checkpoint payload.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns><see langword="true"/> if the job row existed and was updated; otherwise <see langword="false"/>.</returns>
    public async Task<bool> SaveCheckpointAsync(Guid jobId, ReadOnlyMemory<byte> checkpointUtf8, CancellationToken ct)
    {
        var bytes = checkpointUtf8.ToArray();
        return await NonQueryAsync(
            SaveCheckpointSql,
            (JobId: jobId, Checkpoint: bytes),
            static (ps, s) =>
            {
                P.Add(ps, "id", s.JobId);
                P.Add(ps, "checkpoint", s.Checkpoint, NpgsqlDbType.Jsonb);
            },
            ct) == 1;
    }
}
