using System.Globalization;
using System.Text.RegularExpressions;

namespace PgBolt.Cli;

internal enum CliCommandKind
{
    Help,
    Migrate,
    Script,
    Status,
    DlqList,
    DlqRequeue,
    DlqPurge,
    QueueList,
    QueuePause,
    QueueResume,
    QueueLimit,
    QueueRateLimit,
    RecurringList,
    RecurringTrigger,
    RecurringPause,
    RecurringResume,
    AuditList,
}

internal enum QueueLimitMode
{
    Set,
    Unlimited,
    Reset,
}

internal sealed record CliOptions(
    CliCommandKind Command,
    string Schema,
    string? ConnectionString,
    TimeSpan? LockTimeout,
    int FromVersion,
    string? Queue,
    string? TypeFilter,
    int Limit,
    string? TargetId,
    QueueLimitMode LimitMode,
    int? MaxConcurrency,
    double? RateLimit,
    bool ClearRateLimit,
    string? Actor);

internal sealed record ParseOutcome(CliOptions? Options, string? Error);

internal static partial class CliArgs
{
    internal const string DefaultSchema = "pgbolt";
    internal const string ConnectionEnvVar = "PGBOLT_CONNECTION";
    internal const int DefaultDlqListLimit = 50;
    internal const int DefaultDlqMutateLimit = 100;
    internal const int DefaultAuditLimit = 50;
    internal const int MaxListLimit = 1000;
    internal const int MaxPurgeLimit = 10_000;
    internal const double MaxLockTimeoutSeconds = 86_400;

    internal const string UsageText = """
        PgBolt CLI (pgbolt)

        Usage:
          pgbolt migrate [--connection <cs>] [--schema pgbolt] [--lock-timeout <seconds>]
          pgbolt script [--schema pgbolt] [--from <version>]
          pgbolt status [--connection <cs>] [--schema pgbolt]

          pgbolt dlq list [--connection <cs>] [--schema pgbolt] [--queue <q>] [--type <t>] [--limit 50]
          pgbolt dlq requeue [--connection <cs>] [--schema pgbolt] [--queue <q>] [--type <t>] [--limit 100]
          pgbolt dlq purge [--connection <cs>] [--schema pgbolt] [--queue <q>] [--type <t>] [--limit 100]

          pgbolt queue list [--connection <cs>] [--schema pgbolt]
          pgbolt queue pause <queue> [--connection <cs>] [--schema pgbolt]
          pgbolt queue resume <queue> [--connection <cs>] [--schema pgbolt]
          pgbolt queue limit <queue> <max|unlimited|reset> [--connection <cs>] [--schema pgbolt]
          pgbolt queue rate-limit <queue> <rps|clear> [--connection <cs>] [--schema pgbolt]

          pgbolt recurring list [--connection <cs>] [--schema pgbolt]
          pgbolt recurring trigger <id> [--connection <cs>] [--schema pgbolt]
          pgbolt recurring pause <id> [--by <actor>] [--connection <cs>] [--schema pgbolt]
          pgbolt recurring resume <id> [--by <actor>] [--connection <cs>] [--schema pgbolt]

          pgbolt audit list [--connection <cs>] [--schema pgbolt] [--limit 50]

        Options:
          -c, --connection <cs>    PostgreSQL connection string (or set PGBOLT_CONNECTION)
          --schema <name>          Target schema name (default: pgbolt)
          -h, --help               Show this help text

        Exit codes:
          0  Success
          1  Runtime error
          2  Usage or argument error
        """;

    [GeneratedRegex("^[a-z_][a-z0-9_]{0,62}$", RegexOptions.CultureInvariant)]
    private static partial Regex SchemaPattern();

    internal static string ValidateSchema(string schema)
    {
        if (string.IsNullOrWhiteSpace(schema) || !SchemaPattern().IsMatch(schema))
        {
            throw new ArgumentException($"Invalid schema name '{schema}'. Expected ^[a-z_][a-z0-9_]{{0,62}}$.", nameof(schema));
        }

        return schema;
    }

    public static ParseOutcome Parse(string[] args, Func<string, string?> getEnv)
    {
        if (args.Length == 0)
        {
            return new ParseOutcome(null, "No command specified.");
        }

        if (ContainsHelpFlag(args))
        {
            return new ParseOutcome(HelpOptions(), null);
        }

        var (positionals, flags, flagError) = SplitArgs(args);
        if (flagError is not null)
        {
            return new ParseOutcome(null, flagError);
        }

        if (positionals.Count == 0)
        {
            return new ParseOutcome(null, "No command specified.");
        }

        var resolved = ResolveCommand(positionals);
        if (resolved.Error is not null)
        {
            return new ParseOutcome(null, resolved.Error);
        }

        return BuildOptions(resolved.Command, resolved.Queue, resolved.TargetId, resolved.Value, flags, getEnv);
    }

    private static bool ContainsHelpFlag(string[] args)
    {
        for (var i = 0; i < args.Length; i++)
        {
            if (args[i] is "--help" or "-h")
            {
                return true;
            }
        }

        return false;
    }

    private static (List<string> Positionals, Dictionary<string, string> Flags, string? Error) SplitArgs(string[] args)
    {
        var positionals = new List<string>();
        var flags = new Dictionary<string, string>(StringComparer.Ordinal);

        for (var i = 0; i < args.Length; i++)
        {
            var token = args[i];
            if (token == "-c")
            {
                token = "--connection";
            }
            else if (token.StartsWith("-c=", StringComparison.Ordinal))
            {
                token = "--connection=" + token[3..];
            }

            if (!token.StartsWith("--", StringComparison.Ordinal))
            {
                positionals.Add(token);
                continue;
            }

            var eqIndex = token.IndexOf('=', StringComparison.Ordinal);
            string name;
            string value;
            if (eqIndex >= 0)
            {
                name = token[..eqIndex];
                value = token[(eqIndex + 1)..];
            }
            else
            {
                name = token;
                if (i + 1 >= args.Length)
                {
                    return (positionals, flags, $"Missing value for option '{name}'.");
                }

                value = args[++i];
            }

            if (!IsKnownFlag(name))
            {
                return (positionals, flags, $"Unknown option '{name}'.");
            }

            if (flags.ContainsKey(name))
            {
                return (positionals, flags, $"Option '{name}' was specified more than once.");
            }

            flags[name] = value;
        }

        return (positionals, flags, null);
    }

    private static bool IsKnownFlag(string name) => name is
        "--connection"
        or "--schema"
        or "--lock-timeout"
        or "--from"
        or "--queue"
        or "--type"
        or "--limit"
        or "--by";

    private static (CliCommandKind Command, string? Queue, string? TargetId, string? Value, string? Error) ResolveCommand(
        List<string> pos)
    {
        return pos[0] switch
        {
            "migrate" => Exact(pos, 1, CliCommandKind.Migrate),
            "script" => Exact(pos, 1, CliCommandKind.Script),
            "status" => Exact(pos, 1, CliCommandKind.Status),
            "dlq" => ResolveDlq(pos),
            "queue" => ResolveQueue(pos),
            "recurring" => ResolveRecurring(pos),
            "audit" => ResolveAudit(pos),
            _ => (CliCommandKind.Help, null, null, null, $"Unknown command '{pos[0]}'."),
        };
    }

    private static (CliCommandKind, string?, string?, string?, string?) ResolveDlq(List<string> pos)
    {
        if (pos.Count < 2)
        {
            return (CliCommandKind.Help, null, null, null, "Missing 'dlq' subcommand (expected: list, requeue, purge).");
        }

        return pos[1] switch
        {
            "list" => Exact(pos, 2, CliCommandKind.DlqList),
            "requeue" => Exact(pos, 2, CliCommandKind.DlqRequeue),
            "purge" => Exact(pos, 2, CliCommandKind.DlqPurge),
            _ => (CliCommandKind.Help, null, null, null, $"Unknown 'dlq' subcommand '{pos[1]}'."),
        };
    }

    private static (CliCommandKind, string?, string?, string?, string?) ResolveQueue(List<string> pos)
    {
        if (pos.Count < 2)
        {
            return (CliCommandKind.Help, null, null, null, "Missing 'queue' subcommand (expected: list, pause, resume, limit, rate-limit).");
        }

        return pos[1] switch
        {
            "list" => Exact(pos, 2, CliCommandKind.QueueList),
            "pause" => WithQueue(pos, 3, CliCommandKind.QueuePause, needsValue: false),
            "resume" => WithQueue(pos, 3, CliCommandKind.QueueResume, needsValue: false),
            "limit" => WithQueue(pos, 4, CliCommandKind.QueueLimit, needsValue: true),
            "rate-limit" => WithQueue(pos, 4, CliCommandKind.QueueRateLimit, needsValue: true),
            _ => (CliCommandKind.Help, null, null, null, $"Unknown 'queue' subcommand '{pos[1]}'."),
        };
    }

    private static (CliCommandKind, string?, string?, string?, string?) ResolveRecurring(List<string> pos)
    {
        if (pos.Count < 2)
        {
            return (CliCommandKind.Help, null, null, null, "Missing 'recurring' subcommand (expected: list, trigger, pause, resume).");
        }

        return pos[1] switch
        {
            "list" => Exact(pos, 2, CliCommandKind.RecurringList),
            "trigger" => WithTargetId(pos, CliCommandKind.RecurringTrigger),
            "pause" => WithTargetId(pos, CliCommandKind.RecurringPause),
            "resume" => WithTargetId(pos, CliCommandKind.RecurringResume),
            _ => (CliCommandKind.Help, null, null, null, $"Unknown 'recurring' subcommand '{pos[1]}'."),
        };
    }

    private static (CliCommandKind, string?, string?, string?, string?) ResolveAudit(List<string> pos)
    {
        if (pos.Count < 2)
        {
            return (CliCommandKind.Help, null, null, null, "Missing 'audit' subcommand (expected: list).");
        }

        return pos[1] switch
        {
            "list" => Exact(pos, 2, CliCommandKind.AuditList),
            _ => (CliCommandKind.Help, null, null, null, $"Unknown 'audit' subcommand '{pos[1]}'."),
        };
    }

    private static (CliCommandKind, string?, string?, string?, string?) Exact(
        List<string> pos, int expectedCount, CliCommandKind kind)
    {
        if (pos.Count != expectedCount)
        {
            return (CliCommandKind.Help, null, null, null, $"Unexpected argument '{pos[expectedCount]}'.");
        }

        return (kind, null, null, null, null);
    }

    private static (CliCommandKind, string?, string?, string?, string?) WithQueue(
        List<string> pos, int expectedCount, CliCommandKind kind, bool needsValue)
    {
        if (pos.Count < expectedCount)
        {
            var missing = pos.Count < 3 ? "<queue>" : "<value>";
            return (CliCommandKind.Help, null, null, null, $"Missing required argument {missing}.");
        }

        if (pos.Count > expectedCount)
        {
            return (CliCommandKind.Help, null, null, null, $"Unexpected argument '{pos[expectedCount]}'.");
        }

        if (string.IsNullOrWhiteSpace(pos[2]))
        {
            return (CliCommandKind.Help, null, null, null, "Queue name must not be empty.");
        }

        return (kind, pos[2], null, needsValue ? pos[3] : null, null);
    }

    private static (CliCommandKind, string?, string?, string?, string?) WithTargetId(
        List<string> pos, CliCommandKind kind)
    {
        if (pos.Count < 3)
        {
            return (CliCommandKind.Help, null, null, null, "Missing required argument <id>.");
        }

        if (pos.Count > 3)
        {
            return (CliCommandKind.Help, null, null, null, $"Unexpected argument '{pos[3]}'.");
        }

        if (string.IsNullOrWhiteSpace(pos[2]))
        {
            return (CliCommandKind.Help, null, null, null, "Recurring job id must not be empty.");
        }

        return (kind, null, pos[2], null, null);
    }

    private static ParseOutcome BuildOptions(
        CliCommandKind command,
        string? queuePositional,
        string? targetId,
        string? valuePositional,
        Dictionary<string, string> flags,
        Func<string, string?> getEnv)
    {
        var allowedError = ValidateAllowedFlags(command, flags);
        if (allowedError is not null)
        {
            return new ParseOutcome(null, allowedError);
        }

        var schema = flags.TryGetValue("--schema", out var rawSchema) ? rawSchema : DefaultSchema;
        if (!SchemaPattern().IsMatch(schema))
        {
            return new ParseOutcome(null, $"Invalid schema name '{schema}'. Allowed: ^[a-z_][a-z0-9_]{{0,62}}$.");
        }

        string? connection = null;
        if (command != CliCommandKind.Script)
        {
            connection = flags.TryGetValue("--connection", out var rawConn)
                ? rawConn
                : getEnv(ConnectionEnvVar);
            if (string.IsNullOrWhiteSpace(connection))
            {
                return new ParseOutcome(null, $"Missing connection string. Pass --connection <cs> or set {ConnectionEnvVar}.");
            }
        }

        var fromVersion = 0;
        if (flags.TryGetValue("--from", out var rawFrom))
        {
            if (!int.TryParse(rawFrom, NumberStyles.Integer, CultureInfo.InvariantCulture, out fromVersion) || fromVersion < 0)
            {
                return new ParseOutcome(null, $"Invalid --from value '{rawFrom}'. Expected a non-negative integer.");
            }
        }

        TimeSpan? lockTimeout = null;
        if (flags.TryGetValue("--lock-timeout", out var rawTimeout))
        {
            if (!double.TryParse(rawTimeout, NumberStyles.Float, CultureInfo.InvariantCulture, out var seconds)
                || !double.IsFinite(seconds)
                || seconds <= 0
                || seconds > MaxLockTimeoutSeconds)
            {
                return new ParseOutcome(
                    null,
                    $"Invalid --lock-timeout value '{rawTimeout}'. Expected a positive number of seconds up to {MaxLockTimeoutSeconds:0}.");
            }

            lockTimeout = TimeSpan.FromSeconds(seconds);
        }

        var limit = DefaultLimitFor(command);
        if (flags.TryGetValue("--limit", out var rawLimit))
        {
            var maxLimit = command == CliCommandKind.DlqPurge ? MaxPurgeLimit : MaxListLimit;
            if (!int.TryParse(rawLimit, NumberStyles.Integer, CultureInfo.InvariantCulture, out limit)
                || limit < 1
                || limit > maxLimit)
            {
                return new ParseOutcome(null, $"Invalid --limit value '{rawLimit}'. Expected an integer between 1 and {maxLimit}.");
            }
        }

        string? queue = queuePositional;
        if (flags.TryGetValue("--queue", out var rawQueue))
        {
            if (string.IsNullOrWhiteSpace(rawQueue))
            {
                return new ParseOutcome(null, "Option --queue must not be empty.");
            }

            queue = rawQueue;
        }

        string? typeFilter = null;
        if (flags.TryGetValue("--type", out var rawType))
        {
            if (string.IsNullOrWhiteSpace(rawType))
            {
                return new ParseOutcome(null, "Option --type must not be empty.");
            }

            typeFilter = rawType;
        }

        string? actor = null;
        if (flags.TryGetValue("--by", out var rawActor))
        {
            if (string.IsNullOrWhiteSpace(rawActor))
            {
                return new ParseOutcome(null, "Option --by must not be empty.");
            }

            actor = rawActor;
        }

        var limitMode = QueueLimitMode.Reset;
        int? maxConcurrency = null;
        if (command == CliCommandKind.QueueLimit)
        {
            var parsedLimit = ParseQueueLimit(valuePositional!);
            if (parsedLimit.Error is not null)
            {
                return new ParseOutcome(null, parsedLimit.Error);
            }

            limitMode = parsedLimit.Mode;
            maxConcurrency = parsedLimit.Value;
        }

        double? rateLimit = null;
        var clearRateLimit = false;
        if (command == CliCommandKind.QueueRateLimit)
        {
            var parsedRate = ParseRateLimit(valuePositional!);
            if (parsedRate.Error is not null)
            {
                return new ParseOutcome(null, parsedRate.Error);
            }

            rateLimit = parsedRate.Rate;
            clearRateLimit = parsedRate.Clear;
        }

        return new ParseOutcome(
            new CliOptions(
                command,
                schema,
                connection,
                lockTimeout,
                fromVersion,
                queue,
                typeFilter,
                limit,
                targetId,
                limitMode,
                maxConcurrency,
                rateLimit,
                clearRateLimit,
                actor),
            null);
    }

    private static string? ValidateAllowedFlags(CliCommandKind command, Dictionary<string, string> flags)
    {
        foreach (var key in flags.Keys)
        {
            if (key == "--schema")
            {
                continue;
            }

            if (key == "--connection" && command != CliCommandKind.Script)
            {
                continue;
            }

            var allowed = key switch
            {
                "--lock-timeout" => command == CliCommandKind.Migrate,
                "--from" => command == CliCommandKind.Script,
                "--queue" => command is CliCommandKind.DlqList or CliCommandKind.DlqRequeue or CliCommandKind.DlqPurge,
                "--type" => command is CliCommandKind.DlqList or CliCommandKind.DlqRequeue or CliCommandKind.DlqPurge,
                "--limit" => command is CliCommandKind.DlqList or CliCommandKind.DlqRequeue or CliCommandKind.DlqPurge or CliCommandKind.AuditList,
                "--by" => command is CliCommandKind.RecurringPause or CliCommandKind.RecurringResume,
                _ => false,
            };

            if (!allowed)
            {
                return $"Option '{key}' is not supported for this command.";
            }
        }

        return null;
    }

    private static int DefaultLimitFor(CliCommandKind command) => command switch
    {
        CliCommandKind.DlqList => DefaultDlqListLimit,
        CliCommandKind.DlqRequeue or CliCommandKind.DlqPurge => DefaultDlqMutateLimit,
        CliCommandKind.AuditList => DefaultAuditLimit,
        _ => DefaultDlqListLimit,
    };

    private static (QueueLimitMode Mode, int? Value, string? Error) ParseQueueLimit(string raw)
    {
        if (string.Equals(raw, "unlimited", StringComparison.OrdinalIgnoreCase))
        {
            return (QueueLimitMode.Unlimited, null, null);
        }

        if (string.Equals(raw, "reset", StringComparison.OrdinalIgnoreCase))
        {
            return (QueueLimitMode.Reset, null, null);
        }

        if (int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) && value >= 0)
        {
            return (QueueLimitMode.Set, value, null);
        }

        return (QueueLimitMode.Reset, null, $"Invalid queue limit '{raw}'. Expected a non-negative integer, 'unlimited', or 'reset'.");
    }

    private static (double? Rate, bool Clear, string? Error) ParseRateLimit(string raw)
    {
        if (string.Equals(raw, "clear", StringComparison.OrdinalIgnoreCase))
        {
            return (null, true, null);
        }

        if (double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var rate)
            && double.IsFinite(rate)
            && rate > 0)
        {
            return (rate, false, null);
        }

        return (null, false, $"Invalid rate limit '{raw}'. Expected a positive finite number or 'clear'.");
    }

    private static CliOptions HelpOptions() =>
        new(
            CliCommandKind.Help,
            DefaultSchema,
            ConnectionString: null,
            LockTimeout: null,
            FromVersion: 0,
            Queue: null,
            TypeFilter: null,
            Limit: DefaultDlqListLimit,
            TargetId: null,
            LimitMode: QueueLimitMode.Reset,
            MaxConcurrency: null,
            RateLimit: null,
            ClearRateLimit: false,
            Actor: null);
}
