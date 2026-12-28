using System.Text;
using System.Text.RegularExpressions;

namespace PgBolt.Postgres.Schema;

/// <summary>Embedded SQL migration definition.</summary>
/// <param name="Version">Monotonic migration version number.</param>
/// <param name="Name">Descriptive migration name.</param>
/// <param name="Sql">SQL script body with <c>{schema}</c> placeholders.</param>
public sealed record Migration(int Version, string Name, string Sql)
{
    /// <summary>True when the migration contains the <c>-- pgbolt: no-transaction</c> directive.</summary>
    public bool IsNonTransactional => PgBoltMigrations.IsNonTransactional(Sql);
}

/// <summary>Catalog of embedded PgBolt schema migrations and SQL script export helpers.</summary>
public static partial class PgBoltMigrations
{
    internal const string LockKeySql = "SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:schema:' || @lock_key, 0))";
    internal const string TryLockKeySql = "SELECT pg_try_advisory_xact_lock(hashtextextended('pgbolt:schema:' || @lock_key, 0))";
    internal const string SessionLockSql = "SELECT pg_advisory_lock(hashtextextended('pgbolt:schema:' || @lock_key, 0))";
    internal const string SessionUnlockSql = "SELECT pg_advisory_unlock(hashtextextended('pgbolt:schema:' || @lock_key, 0))";
    internal const string NoTransactionDirective = "-- pgbolt: no-transaction";

    internal const string BootstrapSql = """
        CREATE SCHEMA IF NOT EXISTS {schema};
        CREATE TABLE IF NOT EXISTS {schema}.schema_version (version int PRIMARY KEY, applied_at timestamptz NOT NULL);
        """;

    internal static bool IsNonTransactional(string sql)
    {
        if (string.IsNullOrEmpty(sql))
        {
            return false;
        }

        var trimmed = sql.AsSpan().TrimStart();
        return trimmed.StartsWith(NoTransactionDirective.AsSpan(), StringComparison.OrdinalIgnoreCase);
    }

    [GeneratedRegex(@"\.V(\d{3})__([a-z0-9_]+)\.sql$")]
    private static partial Regex ResourceName();

    /// <summary>All embedded migrations ordered by ascending version.</summary>
    public static IReadOnlyList<Migration> All { get; } = Load();

    /// <summary>Version number of the latest embedded migration.</summary>
    public static int LatestVersion => All[^1].Version;

    /// <summary>True if the schema is missing (null) or older than the code (§4). A newer schema does not need an upgrade.</summary>
    internal static bool IsOutdated(int? version) => version is null || version < LatestVersion;

    /// <summary>Builds a script for manual application (AutoMigrate = false) containing migrations newer than fromVersion.</summary>
    public static string GetScript(string schema, int fromVersion = 0)
    {
        SchemaName.Validate(schema);
        var pending = All.Where(m => m.Version > fromVersion).ToList();
        var sb = new StringBuilder();
        sb.Append("BEGIN;\n");
        sb.Append($"SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:schema:{schema}', 0));\n");
        sb.Append(Render(BootstrapSql, schema)).Append('\n');
        var inTx = true;
        foreach (var m in pending)
        {
            if (m.IsNonTransactional)
            {
                if (inTx)
                {
                    sb.Append("COMMIT;\n");
                    inTx = false;
                }

                sb.Append($"-- V{m.Version:D3} {m.Name} (no-transaction)\n");
                sb.Append(Render(m.Sql, schema)).Append('\n');
                sb.Append($"INSERT INTO {schema}.schema_version (version, applied_at) VALUES ({m.Version}, now());\n");
                continue;
            }

            if (!inTx)
            {
                sb.Append("BEGIN;\n");
                sb.Append($"SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:schema:{schema}', 0));\n");
                inTx = true;
            }

            sb.Append($"-- V{m.Version:D3} {m.Name}\n");
            sb.Append(Render(m.Sql, schema)).Append('\n');
            sb.Append($"INSERT INTO {schema}.schema_version (version, applied_at) VALUES ({m.Version}, now());\n");
        }

        if (inTx)
        {
            sb.Append("COMMIT;\n");
        }

        return sb.ToString();
    }

    internal static string Render(string sql, string schema) => sql.Replace("{schema}", schema, StringComparison.Ordinal);

    private static List<Migration> Load()
    {
        var assembly = typeof(PgBoltMigrations).Assembly;
        var list = new List<Migration>();
        foreach (var name in assembly.GetManifestResourceNames())
        {
            var match = ResourceName().Match(name);
            if (!match.Success)
                continue;
            using var stream = assembly.GetManifestResourceStream(name)!;
            using var reader = new StreamReader(stream);
            list.Add(new Migration(int.Parse(match.Groups[1].Value), match.Groups[2].Value, reader.ReadToEnd()));
        }
        list.Sort((a, b) => a.Version.CompareTo(b.Version));
        if (list.Count == 0 || list.Select((m, i) => m.Version != i + 1).Any(x => x))
            throw new InvalidOperationException("PgBolt migrations must be numbered V001, V002, ... without gaps.");
        return list;
    }
}
