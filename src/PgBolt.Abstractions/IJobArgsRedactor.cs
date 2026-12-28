namespace PgBolt;

/// <summary>Redacts sensitive data from job arguments and exception details before display or export.</summary>
public interface IJobArgsRedactor
{
    /// <summary>Redacts sensitive fields from serialized JSON job arguments.</summary>
    /// <param name="jobType">Registered job type name.</param>
    /// <param name="argsJson">Raw JSON arguments string.</param>
    /// <returns>Redacted JSON string safe for display or export.</returns>
    string RedactArgs(string jobType, string argsJson);

    /// <summary>Redacts sensitive values from exception messages or stack traces.</summary>
    /// <param name="jobType">Registered job type name.</param>
    /// <param name="messageOrStackTrace">Raw exception message or stack trace text.</param>
    /// <returns>Redacted exception text safe for display or export.</returns>
    string RedactException(string jobType, string messageOrStackTrace);
}
