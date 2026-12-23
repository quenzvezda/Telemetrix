---
status: accepted
---

# Operate dead letters with a command of the Transformer

Operators inspect and replay dead letters with `dead-letters`, a command of the Transformer's own binary: `dotnet Telemetrix.Transformer.dll dead-letters list|show|replay|history`. It runs beside the service, for example through `docker compose exec`, and reads the same configuration. On 2026-12-23 the reviewer asked the agent to work on issue #11 on its own, from research to implementation; ADR-0025 to ADR-0028 record the choices it made, for review.

The same binary means the same validation. A dead letter that this version would still reject as invalid is refused before anything is published. No port is opened and no login is invented: whoever can run the command already holds the Transformer's Kafka and database credentials, and those credentials are the permission.

Inspection assigns the topic's partition directly. It never subscribes and never commits, so it neither joins a consumer group nor moves an offset. Kafka has no index for Asset, Batch or reason, so the command reads backwards from the newest dead letter. Each page is bounded twice, in results and in dead letters read, and says how to continue when a bound is reached.

## Considered Options

- **A page in the web view of issue #10** — the friendlier view, but #10 is not designed yet, and a page that starts replays needs a login and CSRF protection that nothing in this project has. The inspection and replay code does not depend on the command, so that page can reuse it.
- **HTTP endpoints on the Transformer's port 5102** — the same missing login, on a port that is published for health checks and metrics.
- **Kafka UI** — shows payloads, but knows nothing about Batches, and replaying by hand is the manual copying that the issue wants to remove.
- **A separate tool project** — another thing to deploy, and its validation could differ from the running Transformer's.

## Consequences

The command works on `plant.telemetry.dlq` as the Transformer creates it, with one partition (ADR-0007); it stops with a message if there are more. A dead letter is addressed by its offset.
