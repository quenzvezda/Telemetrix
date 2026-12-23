# M12 review package: post-storage workflows

Change: [`add-prefect-workflows`](../openspec/changes/add-prefect-workflows/) · Issue: [#9](https://github.com/quenzvezda/Telemetrix/issues/9) · Branch: `m12-add-prefect-workflows`

M12 was built on a machine without Docker. Everything that needs a container was verified in CI only; section 3 lists the evidence and section 4 what is left for a person with Docker. Until those checks pass, M12 stays *In review*.

## 1. Decisions to review

| Question | Chosen | ADR |
| --- | --- | --- |
| Where flows run | An optional Compose profile with a Prefect server and one runner container; metadata in SQLite, outside the telemetry database | [0022](adr/0022-run-post-storage-workflows-in-an-optional-prefect-bundle.md) |
| How new data is found | Polling closed five-minute windows with a watermark per Asset and a one-hour lookback; PostgreSQL locks instead of Prefect's concurrency limit, which kept its slot after a killed run | [0023](adr/0023-poll-closed-windows-with-a-per-asset-watermark.md) |
| Where results go | Two dedicated tables and a writer role that cannot change Measurements | [0024](adr/0024-store-analysis-results-in-dedicated-tables.md) |

No .NET service, Kafka contract or existing table changes.

## 2. What to read

- `deploy/sql/migrations/005_analysis.sql`: once it is applied to a database you keep, a correction needs a new migration.
- `deploy/workflows/src/telemetrix_workflows/processing.py` and `store.py`: windows, locks and transactions.
- `deploy/workflows/flows/outlier_summary.py`: schedule, retries and backfill.
- `deploy/docker-compose.yml`: services `prefect-server` and `workflow-runner`.

## 3. Automated evidence

[CI run 45](https://github.com/quenzvezda/Telemetrix/actions/runs/50998134034) on commit `8734ee2`: all nine checks passed.

| Job | What it shows |
| --- | --- |
| `python-workflows` | 109 unit tests and 19 tests against TimescaleDB: missed windows, a long ingestion outage, a lagging Asset, late Measurements, a killed session, two runs competing for one window, backfills, an unreachable database without its password in the error, and the documented queries as a reader |
| `build-test` | Migration 005 applies twice and keeps its rows; the writer role writes only the two analysis tables, the reader role only selects |
| `workflows-review` | `scripts/Test-M12Workflows.ps1`: image build, set-up from the README, a manual run, a backfill, a rejected backfill, a broken flow file, the README flow added to a running bundle, a runner killed during a run, history after recreating the containers, and the clean-up |

Memory in that run with one active flow run: `prefect-server` 224 MiB, `workflow-runner` 235 MiB.

## 4. Manual checks

First do the deferred M11 checks: [M11 review, section 4](m11-review.md#4-manual-checks). They leave the pipeline running with a migrated database, which the steps below use.

Run from the repository root in PowerShell, with live data flowing:

```powershell
docker compose -f deploy/docker-compose.yml --profile pipeline up -d
```

### 4.1 Set up the login (task 3.2)

Follow steps 1 to 4 of [Set up](../deploy/workflows/README.md#set-up), including the `\password` prompt. CI set the password without the prompt, so this is its first real use.

Expected: the migration output ends with `Applying 005_analysis.sql`, and both containers start:

```powershell
docker compose -f deploy/docker-compose.yml --profile workflows ps prefect-server workflow-runner
```

### 4.2 Manual and scheduled runs

1. Open <http://localhost:4200>, go to **Deployments** and start `outlier-summary/scheduled` with **Quick run**. Expected: the run ends as *Completed*; its logs name the windows per Asset, and its artifact shows them as a table.
2. Wait for the next minute that ends in 2 or 7. Expected: a run appears without your doing.
3. Read the results:

   ```powershell
   docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "SELECT window_start, tag_id, good_count, median_value, outlier_count, flow_run_id FROM tag_window_analysis ORDER BY window_start DESC, tag_id LIMIT 7"
   ```

   Expected: up to seven Tags of a recent window. `outlier_count` is empty for a Tag whose values hardly change.

### 4.3 Ingestion does not depend on the bundle

```powershell
docker compose -f deploy/docker-compose.yml --profile workflows stop workflow-runner prefect-server
```

Run this twice, about 15 seconds apart:

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "SELECT count(*), max(time) FROM measurement"
```

Expected: both values grow, and the `transformer` log shows no new error. Leave the bundle stopped for at least ten minutes, then start it again:

```powershell
docker compose -f deploy/docker-compose.yml --profile workflows up -d prefect-server workflow-runner
```

Expected: the earlier runs are still listed, and after the next scheduled run this lists consecutive five-minute windows without a hole:

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "SELECT DISTINCT window_start FROM tag_window_analysis WHERE window_start > now() - INTERVAL '1 hour' ORDER BY 1"
```

## 5. Known limitations

- The Prefect UI and API have no login; the port is open to the local machine only.
- A run that was active when its runner was killed may stay *Running* in the UI. It blocks nothing; cancel it there.
- Late Measurements older than the one-hour lookback need a backfill.
