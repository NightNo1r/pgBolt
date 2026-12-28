namespace PgBolt.Postgres.Client;

/// <summary>Local cancellation signal for running jobs executed by co-located workers.</summary>
public interface ICancelSignal
{
    void Signal(Guid jobId, string? reason);
    IDisposable Subscribe(Guid jobId, Action<string?> onCancel);
}
