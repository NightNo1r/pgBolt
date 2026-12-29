# Security Policy

## Reporting a Vulnerability

Do not open public issues for suspected security vulnerabilities.

Report vulnerabilities privately using GitHub Security Advisories for `NightNo1r/pgBolt` (`https://github.com/NightNo1r/pgBolt/security/advisories/new`). Include:

- Affected package(s) and version(s)
- Reproduction steps or proof of concept
- Potential impact and suggested mitigation, if known

## Dashboard Security Defaults

- `PgBolt.Dashboard` can expose job arguments, exception messages, and mutating controls (requeue, cancel, pause, trigger).
- Always protect the dashboard route group with authentication and authorization policies before exposing it outside a private network.
- Require explicit opt-in for mutating operations and keep CSRF/origin protections enabled when hosting behind a reverse proxy.
- When running behind a proxy that rewrites the path prefix, configure `ForwardedHeadersMiddleware` and validate trusted proxy addresses.

## PII and Sensitive Data Guidance

- Avoid storing raw secrets, tokens, or unredacted personal data in job arguments, headers, or exception messages.
- Prefer passing opaque entity identifiers and fetching sensitive fields inside the job handler.
- Implement `IJobArgsRedactor` to scrub arguments and exception text before displaying or exporting them in operational UIs and logs.
