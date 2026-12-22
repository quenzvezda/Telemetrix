# Design

## Context

See [proposal.md](proposal.md) for motivation and the [spec](specs/post-storage-workflows/spec.md) for behaviour. Facts that shape the approach:

- The Query SDK (M11) opens read-only sessions, filters by source timestamp and not by ingest time, and returns `ingested_at` with each Measurement.
- Batches are keyed by Asset and processed in source-timestamp order per Asset (ADR-0004, NFR-05). One Asset can lag another.
- The edge buffer is sized for at least one hour at default load (ADR-0013), so whole windows can arrive late.
- Kafka offsets are committed after the database write. There is no atomic post-storage trigger, and adding one would change the Transformer.
- Raw Measurements expire after 30 days when migration 001 is applied. Migrations are applied explicitly.
- Compose interpolates the whole file whichever profile is active, so a `${VAR:?}` in an optional service would break the default startup.
- From the Prefect documentation (read 2026-12-22): SQLite is recommended for lightweight, single-server deployments; `serve` runs each flow run in its own subprocess, pauses schedules on shutdown by default, and resumes its deployments when it starts; client and server should run the same version; a minor release may contain incompatible changes.

## Goals / Non-Goals

**Goals:**
- Few containers, and no dependency from the ingestion path to the bundle.
- Correctness that rests on the database, not on the orchestrator behaving well.
- A flow folder a user can extend without learning work pools.

**Non-Goals:**
- Work pools, remote or per-run container execution, Prefect Cloud, high availability.
- Event-driven triggers from the Transformer.
- A Grafana dashboard for analysis results, SDK methods for them, and the shared lineage model of issue #13.
- Multi-user access or exposing the UI beyond the local machine.

## Decisions

### Bundle: one server, one serving runner, SQLite (ADR-0022)
Profile `workflows` adds two services, both on Prefect 3.9.8 with Python 3.13:

| Service | Image | Role |
| --- | --- | --- |
| `prefect-server` | `prefecthq/prefect:3.9.8-python3.13` | API, UI and scheduler; SQLite in volume `prefect-data`; health check on `/api/health` |
| `workflow-runner` | built from `deploy/workflows/Dockerfile` on the same image | Query SDK, requirements and `serve.py`; `restart: on-failure:5`, so a missing setting ends in a stopped container instead of an endless loop |

The UI port is bound to `127.0.0.1:4200`, and the allowed CORS origin is limited to the UI's own address, because the API has no login in this setup. Exposing it further requires Prefect's basic authentication, which the README links to.

*Alternatives:* a work pool with a worker (closer to production, but each flow needs a deploy step); a dedicated PostgreSQL (another container for a single-user server); a database inside TimescaleDB (shares load and downtime with ingestion).

### Flow contract
`deploy/workflows/flows/` is mounted read-only. Each `*.py` file not starting with `_` exposes `deployments()`, which returns the deployments to serve. `serve.py` imports each file, logs and skips one that fails, exits when none load, and calls `serve(..., pause_on_shutdown=False)`. New files need a runner restart; new dependencies in `requirements.txt` need an image rebuild. Because serving resumes deployments at start, a schedule paused in the UI becomes active again after a runner restart; the README says so and shows how to disable a schedule in the flow file.

Shared code lives in the package `telemetrix_workflows`: `windows` (pure window arithmetic), `outliers` (pure statistics), `store` (result writes) and `settings`.

### Windows, watermark and lookback (ADR-0023)
The unit of work is one Asset and one epoch-aligned window `[start, start + length)`. Defaults: window 5 minutes, schedule every 5 minutes, settle delay 2 minutes, lookback 1 hour, first run 24 hours back, at most 288 new windows per Asset and run.

For each Asset, with `horizon` = the end of the last window that ended before now minus the settle delay:

1. Recompute the windows in `[watermark - lookback, watermark)`.
2. Ask the SDK for the first Measurement in `[watermark, horizon)` with `limit=1`. If there is none, stop and leave the watermark unchanged.
3. Process the window holding that Measurement, move the watermark to its end, and repeat from step 2 up to the run limit.

The lookback is relative to the watermark, not to the present. During an ingestion outage the watermark therefore stands still, however long the outage lasts, and the window the outage cut short is recomputed once data returns. Per-Asset watermarks keep a lagging Asset from being skipped because another one is current.

*Alternatives:* recomputing the last N windows without state (long downtime needs a manual backfill); one global watermark (loses a lagging Asset); an outbox event from the Transformer (touches the write path that M4 protects).

### Writing a window
One transaction on a separate psycopg connection, because SDK sessions are read-only:

1. `pg_advisory_xact_lock` on a hash of analysis, Asset, window start and length.
2. Read the window through the SDK and compute. The read starts after the lock is held, so a run that waited sees at least the data of the run before it.
3. Upsert one row per Tag, then upsert the watermark with `GREATEST`. Backfills skip the watermark.
4. Commit.

A window without Measurements writes nothing, so results outlive raw retention. The SDK's statement timeout bounds how long the lock is held.

A scheduled run first claims the Asset with `pg_try_advisory_lock` on the store's connection and skips the Asset when another run holds it, so runs do not repeat each other's work. This is only an optimisation: correctness comes from the window lock and the upsert, and also holds for a flow started outside Prefect. Prefect's own deployment concurrency limit was planned first and rejected after a local test: a killed runner kept the slot and blocked the schedule (ADR-0023). Backfill is a separate deployment with parameters `start`, `end` and `asset_id`; it rejects a start older than 30 days, configurable for databases without retention. Tasks retry twice on connection errors and timeouts, not on invalid input or missing privileges.

### Outlier summary
Statistics use Good, non-null values. An outlier has `0.6745 * |value - median| / MAD > 3.5`. With fewer than ten values or a MAD of 0 the count is null, which also covers on/off Tags such as `Running`. A run publishes a short table of processed windows as a Prefect artifact.

*Alternative:* mean and standard deviation — one large outlier inflates both and hides itself.

### Tables and role (ADR-0024)
Migration `005_analysis.sql`, safe to run repeatedly:

- `tag_window_analysis`: `analysis`, `tag_id` (FK), `window_start`, `window_seconds`, counts (`good_count`, `uncertain_count`, `bad_count`, `null_count`), `min_value`, `max_value`, `mean_value`, `median_value`, `mad_value`, `outlier_count`, `outlier_threshold`, `analysis_version`, `flow_run_id`, `computed_at`; primary key `(analysis, tag_id, window_start, window_seconds)`.
- `analysis_watermark`: `analysis`, `asset_id` (FK), `window_seconds`, `processed_until`, `updated_at`; primary key `(analysis, asset_id, window_seconds)`.
- Role `telemetrix_analysis_writer` (`NOLOGIN`): member of `telemetrix_reader`, plus INSERT and UPDATE on these two tables. No DELETE.

The window length is part of both keys, so changing it starts a new series instead of mixing lengths. The operator creates a login in that role with an interactive password and puts the password in `deploy/.env` as `WORKFLOWS_DB_PASSWORD`. Compose passes it with an empty default and the runner checks it at startup.

*Alternatives:* derived Tags in `measurement` (mixes with inline Transformations and needs write access to `measurement`); Prefect artifacts only (not queryable with SQL).

### Verification
- Unit: window arithmetic, watermark planning, statistics, flow discovery.
- Integration: TimescaleDB container with all migrations and a generated workflow login; covers late data, outage, crash, overlap, backfill and permissions.
- Bundle smoke test: `scripts/Test-M12Workflows.ps1` builds and starts the bundle under its own Compose project and volumes, triggers a run, restarts the runner and checks results and history.
- CI job `python-workflows` runs the unit and integration tests; job `workflows-review` runs the smoke test.

## Risks / Trade-offs

- [A Measurement arrives for a window older than the lookback, for example after a dead-letter replay] → documented backfill; replay (issue #11) can later trigger one.
- [Serving flow files loaded from a mounted folder may resolve paths differently in the run subprocess] → proven first, in task 2.1, before other work builds on it.
- [A killed runner leaves a run shown as running] → it holds no slot and its database locks end with its connection, so later runs proceed; the README documents cancelling the stale run.
- [Flows are trusted code with database access] → least-privilege role, read-only mount, local-only port.
- [SQLite limits concurrency] → acceptable for one runner; moving to PostgreSQL is a configuration change that starts a new history.
- [Prefect minor releases can break compatibility] → one pinned version for server and runner, upgraded together.
- [`docker compose down -v` also deletes Prefect history] → documented next to the stop and cleanup commands.
- [M11 is not manually accepted yet] → its checks run together with this milestone's; a defect found there is fixed in `add-query-sdk`.

## Migration Plan

1. Review and apply migrations 004 and 005 with the `migrations` profile.
2. Create the workflow login and set `WORKFLOWS_DB_PASSWORD` in `deploy/.env`.
3. Start the bundle with the `workflows` profile.

Rollback: stop and remove the two services and the `prefect-data` volume. The tables and the role can stay unused, or be dropped with a documented statement. Ingestion needs no step in either direction.
