namespace PgBolt;

/// <summary>Redacts sensitive data from job arguments and exception details before display or export.</summary>
public interface IJobArgsRedactor
{
    string RedactArgs(string jobType, string argsJson);
    string RedactException(string jobType, string messageOrStackTrace);
}
