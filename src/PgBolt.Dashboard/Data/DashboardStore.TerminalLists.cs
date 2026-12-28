using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Data;

internal sealed partial class DashboardStore
{
    private const string SucceededKeysTemplate = """
        SELECT j.id, j.type, j.queue, j.priority, j.attempt, j.max_attempts, j.created_at, j.started_at, j.server_id, j.finished_at, j.state
        FROM {schema}.jobs j {after} ORDER BY j.id DESC LIMIT {portion}
        """;

    private const string SucceededAfter = "WHERE j.id < @after_id";

    private const string SucceededMatches = """
        SELECT k.id, k.type, k.queue, k.priority, k.attempt, k.max_attempts, k.created_at, NULL::timestamptz, k.started_at, k.server_id,
               k.finished_at, false, NULL::smallint, NULL::text, k.id AS o1
        FROM k
        WHERE k.state = 2 AND (@queue::text IS NULL OR k.queue = @queue) AND (@type::text IS NULL OR k.type = @type)
        ORDER BY k.id DESC LIMIT @need
        """;

    private const string TerminalEventsKeysTemplate = """
        SELECT e.at, e.job_id, e.kind, e.message FROM {schema}.job_events e
        WHERE e.kind {kinds} {after}
        ORDER BY e.at DESC, e.job_id DESC LIMIT {portion}
        """;

    private const string TerminalEventsAfter = "AND e.at <= @after_at AND (e.at, e.job_id) < (@after_at, @after_id)";

    private const string TerminalEventsTemplate = """
        SELECT j.id, j.type, j.queue, j.priority, j.attempt, j.max_attempts, j.created_at, NULL::timestamptz, j.started_at, j.server_id,
               j.finished_at, false, k.kind, k.message, k.at AS o1, k.job_id AS o2
        FROM k CROSS JOIN LATERAL (
            SELECT j.id, j.type, j.queue, j.priority, j.attempt, j.max_attempts, j.created_at, j.started_at, j.server_id, j.finished_at
            FROM {schema}.jobs j
            WHERE j.id = k.job_id AND j.state = {state} AND j.finished_at = k.at
              AND (@queue::text IS NULL OR j.queue = @queue) AND (@type::text IS NULL OR j.type = @type)
            OFFSET 0
        ) j
        ORDER BY k.at DESC, k.job_id DESC LIMIT @need
        """;

    private const string TerminalEventsSearchKeysTemplate = """
        SELECT e.at, e.job_id, e.kind, e.message FROM {schema}.job_events e
        WHERE e.kind {kinds}
          AND (@from::timestamptz IS NULL OR e.at >= @from)
          AND (@to::timestamptz IS NULL OR e.at <= @to)
          {after}
        ORDER BY e.at DESC, e.job_id DESC LIMIT {portion}
        """;

    private const string SucceededSearchKeysTemplate = """
        SELECT j.id, j.type, j.queue, j.priority, j.attempt, j.max_attempts, j.created_at, j.started_at, j.server_id, j.finished_at, j.state, j.unique_key
        FROM {schema}.jobs j
        WHERE (@from_id::uuid IS NULL OR j.id >= @from_id)
          AND (@to_id::uuid IS NULL OR j.id <= @to_id)
          {after}
        ORDER BY j.id DESC LIMIT {portion}
        """;

    private const string SucceededSearchAfter = "AND j.id < @after_id";

    private const string SucceededSearchMatches = """
        SELECT k.id, k.type, k.queue, k.priority, k.attempt, k.max_attempts, k.created_at, NULL::timestamptz, k.started_at, k.server_id,
               k.finished_at, false, NULL::smallint, NULL::text, k.id AS o1
        FROM k
        WHERE k.state = 2 AND (@queue::text IS NULL OR k.queue = @queue) AND (@type::text IS NULL OR k.type = @type)
          AND (@q_prefix::text IS NULL OR k.unique_key LIKE @q_prefix ESCAPE '\')
          AND (@from::timestamptz IS NULL OR k.created_at >= @from)
          AND (@to::timestamptz IS NULL OR k.created_at <= @to)
        ORDER BY k.id DESC LIMIT @need
        """;

    private const string TerminalEventsSearchTemplate = """
        SELECT j.id, j.type, j.queue, j.priority, j.attempt, j.max_attempts, j.created_at, NULL::timestamptz, j.started_at, j.server_id,
               j.finished_at, false, k.kind, k.message, k.at AS o1, k.job_id AS o2
        FROM k CROSS JOIN LATERAL (
            SELECT j.id, j.type, j.queue, j.priority, j.attempt, j.max_attempts, j.created_at, j.started_at, j.server_id, j.finished_at, j.unique_key
            FROM {schema}.jobs j
            WHERE j.id = k.job_id AND j.state = {state} AND j.finished_at = k.at
              AND (@queue::text IS NULL OR j.queue = @queue) AND (@type::text IS NULL OR j.type = @type)
            OFFSET 0
        ) j
        WHERE (@q_prefix::text IS NULL OR j.unique_key LIKE @q_prefix ESCAPE '\' OR (@q_like::text IS NOT NULL AND k.message ILIKE @q_like ESCAPE '\'))
        ORDER BY k.at DESC, k.job_id DESC LIMIT @need
        """;

    private string SucceededPortion(string after) => Portion(SucceededKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "id", desc: "id", m: SucceededMatches, morder: "m.o1 DESC");

    private string SucceededSearchPortion(string after) => Portion(SucceededSearchKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "id", desc: "id", m: SucceededSearchMatches, morder: "m.o1 DESC");

    /// <summary>Failed: event kinds 2, 3, 7 and jobs.state = 3; Cancelled: kind 4 and state = 4 (partial index predicates).</summary>
    private string TerminalEventsPortion(bool failed, string after) => Portion(
        TerminalEventsKeysTemplate.Replace("{kinds}", failed ? "IN (2, 3, 7)" : "= 4", StringComparison.Ordinal)
            .Replace("{after}", after, StringComparison.Ordinal),
        last: "at, job_id", desc: "at, job_id", m: TerminalEventsTemplate.Replace("{state}", failed ? "3" : "4", StringComparison.Ordinal),
        morder: "m.o1 DESC, m.o2 DESC");

    private string TerminalEventsSearchPortion(bool failed, string after) => Portion(
        TerminalEventsSearchKeysTemplate.Replace("{kinds}", failed ? "IN (2, 3, 7)" : "= 4", StringComparison.Ordinal)
            .Replace("{after}", after, StringComparison.Ordinal),
        last: "at, job_id", desc: "at, job_id", m: TerminalEventsSearchTemplate.Replace("{state}", failed ? "3" : "4", StringComparison.Ordinal),
        morder: "m.o1 DESC, m.o2 DESC");

    private string SucceededPortionSql => field ??= SucceededPortion("");
    private string SucceededAfterPortionSql => field ??= SucceededPortion(SucceededAfter);
    private string SucceededSearchPortionSql => field ??= SucceededSearchPortion("");
    private string SucceededSearchAfterPortionSql => field ??= SucceededSearchPortion(SucceededSearchAfter);
    private string FailedPortionSql => field ??= TerminalEventsPortion(failed: true, "");
    private string FailedAfterPortionSql => field ??= TerminalEventsPortion(failed: true, TerminalEventsAfter);
    private string FailedSearchPortionSql => field ??= TerminalEventsSearchPortion(failed: true, "");
    private string FailedSearchAfterPortionSql => field ??= TerminalEventsSearchPortion(failed: true, TerminalEventsAfter);
    private string CancelledPortionSql => field ??= TerminalEventsPortion(failed: false, "");
    private string CancelledAfterPortionSql => field ??= TerminalEventsPortion(failed: false, TerminalEventsAfter);
    private string CancelledSearchPortionSql => field ??= TerminalEventsSearchPortion(failed: false, "");
    private string CancelledSearchAfterPortionSql => field ??= TerminalEventsSearchPortion(failed: false, TerminalEventsAfter);

    /// <summary>Failed/Cancelled row key: (at, job_id), where event at equals jobs.finished_at.</summary>
    private static ListKey TerminalEventKey(JobListRow r) => new(r.Id, r.FinishedAt);
}
