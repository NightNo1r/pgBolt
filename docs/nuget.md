# PgBolt

PgBolt runs .NET 10 background jobs on PostgreSQL. Enqueue work in the same database transaction as application data, schedule recurring cron jobs, and run job continuations or nested batches.

| Package | AOT-compatible | Purpose |
| --- | --- | --- |
| `PgBolt.Abstractions` | Yes | Typed contracts, client API, source generator, and Roslyn analyzers |
| `PgBolt.Postgres` | Yes | PostgreSQL client, storage, workflows, scheduler, and schema migrations |
| `PgBolt.Server` | Yes | Hosted workers, queue scheduling, lease renewal, and maintenance loops |
| `PgBolt.Dashboard` | No | Embeddable ASP.NET Core dashboard (Razor components + htmx) |
| `PgBolt.OpenTelemetry` | Yes | OpenTelemetry trace source, meter, histogram views, and cardinality options |
| `PgBolt.Testing.Fakes` | Yes | In-memory fakes and synchronous test harness for unit testing without PostgreSQL |

The `PgBolt.Cli` .NET tool (`pgbolt` command) supports offline schema migration inspection and execution alongside `PgBoltMigrations.GetScript(schema)`.

## Quick start

```sh
dotnet add package PgBolt.Abstractions
dotnet add package PgBolt.Server
```

Use the same version across all PgBolt packages. Workers deliver jobs at least once, so handlers should be idempotent.

## Documentation

- [Integration guide and working example](https://github.com/NightNo1r/pgBolt#quickstart) ([Russian](https://github.com/NightNo1r/pgBolt/blob/main/README.ru.md#quickstart))
- [Production guide](https://github.com/NightNo1r/pgBolt/blob/main/docs/production-guide.md)
- [Observability guide](https://github.com/NightNo1r/pgBolt/blob/main/docs/observability.md)
- [SRE runbooks](https://github.com/NightNo1r/pgBolt/blob/main/docs/runbooks.md)
- [Changelog](https://github.com/NightNo1r/pgBolt/blob/main/CHANGELOG.md)
