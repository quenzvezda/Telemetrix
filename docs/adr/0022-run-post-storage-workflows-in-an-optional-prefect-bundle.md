---
status: accepted
---

# Run post-storage workflows in an optional Prefect bundle

Analysis that spans many Batches runs after storage, in a self-hosted Prefect bundle that is optional and that nothing in the ingestion path depends on. The Compose profile `workflows` adds two services on one pinned Prefect version: a server with the API, UI and scheduler, and one runner container that serves every flow file in a mounted folder.

Prefect keeps its metadata (run history, logs, deployments, schedules) in SQLite on its own volume, never in the telemetry database. One server with one runner is the case Prefect recommends SQLite for.

Flows are trusted code, like Transformation scripts (ADR-0016). The API has no login in this setup, so its port is bound to the local machine; exposing it further requires Prefect's authentication first.

## Considered Options

- **Work pool with a worker** — closer to production, but every flow needs a deploy step and a deployment file.
- **Dedicated PostgreSQL for metadata** — another container for a single-user server. It stays available through one setting, but starts a new history.
- **A Prefect database inside TimescaleDB** — saves a container, but shares load and downtime with ingestion.
- **Inline Transformations** — stateless per Batch by design (ADR-0018), so they cannot summarise a window.

## Consequences

A new flow file needs a runner restart, and a new dependency needs an image rebuild. Serving resumes deployments when it starts, so a schedule paused in the UI becomes active again after a restart. `docker compose down -v` deletes the run history together with the telemetry. Server and runner are upgraded together, because a Prefect minor release may be incompatible.
