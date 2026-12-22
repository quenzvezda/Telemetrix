---
status: accepted
---

# Store analysis results in dedicated tables with their own writer role

Workflow results go into tables of their own, created by migration `005_analysis.sql`: `tag_window_analysis` for results and `analysis_watermark` for progress (ADR-0023). Measurements stay read-only for workflows.

A result is identified by analysis, Tag, window start and window length, so a retry, an overlapping run or a backfill replaces it instead of adding a second one. The window length is part of the key, so changing it starts a new series rather than mixing lengths. Each row records the analysis version, the flow run and the time it was computed; these are kept apart from the window's source time.

The `NOLOGIN` role `telemetrix_analysis_writer` is a member of `telemetrix_reader` (ADR-0021) and may also insert and update these two tables. It has no DELETE and no write access to telemetry. The operator creates the login and supplies its password outside the repository (NFR-10). Reader logins can select the results.

A window without Measurements writes nothing, so results outlive the 30-day raw retention and a backfill cannot erase them.

## Considered Options

- **Derived Tags in `measurement`** — results would appear in the dashboard at once, but would mix with inline Transformation output (ADR-0018) and require write access to `measurement`.
- **Prefect artifacts only** — no migration, but the results could not be queried with SQL and would disappear with the run history.
- **A separate database** — stronger isolation, but results could no longer reference `tag` or be joined with telemetry.

## Consequences

Migration 005 requires migration 004. The Query SDK has no methods for these tables yet; consumers read them with SQL. They have no retention policy: seven Tags with five-minute windows produce about 2,000 rows a day. Whether these results share the lineage model of issue #13 is decided there.
