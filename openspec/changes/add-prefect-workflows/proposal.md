# Proposal

## Why

Analysis that needs more than one Batch, such as a windowed outlier summary, has nowhere to run: inline Transformations are stateless per Batch (ADR-0018), and the Query SDK reads telemetry but schedules nothing ([issue #9](https://github.com/quenzvezda/Telemetrix/issues/9)). Users need to schedule, observe and safely repeat Python workflows over stored Measurements without putting ingestion at risk.

Milestone: M12 — Post-storage workflows (post-M11 backlog). On 2026-12-22 the reviewer chose the four main design options: one serving container, SQLite metadata, polling with a watermark, and dedicated analysis tables.

## What Changes

- FR-60: an optional `workflows` Docker Compose profile runs a self-hosted Prefect server with its UI on `http://localhost:4200` and one runner container. Nothing in the ingestion path depends on it.
- FR-61: users add a Python flow file to a mounted folder, declare extra dependencies in a requirements file, and run, schedule and inspect flows from the UI or the command line.
- FR-62: an example flow summarises outliers and Quality per Tag and fixed UTC window, reading committed Measurements through the Query SDK. Watermarks, a lookback and repeatable writes cover downtime, late Measurements, retries, overlapping runs and backfills.
- FR-63: migration `005_analysis.sql` adds the analysis result and watermark tables and a `telemetrix_analysis_writer` role that can write only those tables. Measurements stay read-only for flows.
- NFR-10, NFR-13: credentials come from `deploy/.env`; unit, database integration and bundle smoke tests run in CI.
- Documentation: setup, adding flows, scheduling, backfill, restart, cleanup, resource needs, and the separation of Prefect metadata from telemetry.

## Capabilities

### New Capabilities
- `post-storage-workflows`: scheduled and manual Python analysis of stored telemetry — the optional orchestration bundle, the flow contract, windowed processing guarantees, and result storage and access.

### Modified Capabilities
None. The bundle uses the Query SDK from M11 (`add-query-sdk`, merged and awaiting manual acceptance) without changing it.

## Impact

- New `deploy/workflows/` (runner image, serving entry point, shared helpers, example flow, tests, README).
- `deploy/docker-compose.yml`: services `prefect-server` and `workflow-runner` in the `workflows` profile, volume `prefect-data`; `deploy/.env.example`: one placeholder.
- Database: migration `005_analysis.sql`, applied explicitly; it requires `004_query_reader.sql`. Existing tables are unchanged.
- New dependency: Prefect 3.9.8 (Apache-2.0), only inside the bundle.
- CI: a `python-workflows` job. No change under `src/` and no Kafka contract change.
- Docs: ADR-0022–0024, CONTEXT.md terms, FR-60–FR-63 in the design document, review package.
