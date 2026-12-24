# Post-storage workflows

Python analysis of telemetry **after** it is stored in TimescaleDB, scheduled and observed with a self-hosted [Prefect](https://www.prefect.io/docs/v3) server. The bundle is optional: collection, transformation and storage never depend on it. Decisions: [ADR-0022](../../docs/adr/0022-run-post-storage-workflows-in-an-optional-prefect-bundle.md), [ADR-0023](../../docs/adr/0023-poll-closed-windows-with-a-per-asset-watermark.md), [ADR-0024](../../docs/adr/0024-store-analysis-results-in-dedicated-tables.md).

This is not the inline Python of [deploy/transformations](../transformations/README.md), which the Transformer runs on one Batch before storage.

> **Verification status.** CI builds and starts the bundle and tests it against TimescaleDB. It has not yet been checked by hand next to the running pipeline; see the [M12 review](../../docs/m12-review.md).

## Set up

1. **Schema.** Review and apply the migrations. `005_analysis.sql` creates the result tables and the `NOLOGIN` role `telemetrix_analysis_writer`; it needs `004_query_reader.sql`.

   ```bash
   docker compose -f deploy/docker-compose.yml --profile migrations run --rm db-migrate
   ```

2. **Login.** Create the login `workflows` in that role and type its password when prompted, so that it never lands in the shell history:

   ```bash
   docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "CREATE ROLE workflows LOGIN IN ROLE telemetrix_analysis_writer"
   ```

   ```bash
   docker compose -f deploy/docker-compose.yml exec -it timescaledb psql -U telemetry -d telemetry -c "\password workflows"
   ```

3. **Password.** Set the same password as `WORKFLOWS_DB_PASSWORD` in `deploy/.env`, which Git ignores. Without it the runner stops with a message naming the setting; other services are not affected.

4. **Start.**

   ```bash
   docker compose -f deploy/docker-compose.yml --profile workflows up -d --build prefect-server workflow-runner
   ```

   Open <http://localhost:4200>. Use `localhost`, not `127.0.0.1`: the API accepts browser requests only from that address.

The UI and API have no login, so the port is bound to the local machine. Before exposing it, configure Prefect's [authentication](https://www.prefect.io/docs/v3/advanced/security-settings).

## The example: `outlier-summary`

For every Asset and five-minute UTC window the flow stores one row per Tag in `tag_window_analysis`: counts by Quality and of null values, minimum, maximum, mean, median and median absolute deviation (MAD) of the Good values, and the number of outliers.

A Good value is an outlier when `0.6745 * |value - median| / MAD > 3.5`. The count is null, not zero, with fewer than ten Good values or a MAD of zero. A MAD of zero means that at least half of the values are equal, as for the on/off Tag `Running`, so a single deviation in an otherwise constant Tag is not counted.

| Deployment | Runs |
| --- | --- |
| `outlier-summary/scheduled` | every five minutes, or with **Run** in the UI |
| `outlier-summary-backfill/manual` | only when you start it, for an interval you choose |

```bash
docker compose -f deploy/docker-compose.yml exec workflow-runner prefect deployment run "outlier-summary/scheduled"
```

Runs, logs, failures and a table of the processed windows are in the UI. Results are also readable by any login in the `telemetrix_reader` role:

```sql
SELECT a.window_start, t.asset_id, t.name, a.good_count, a.bad_count, a.median_value, a.outlier_count
FROM tag_window_analysis a JOIN tag t USING (tag_id)
WHERE a.analysis = 'outlier-summary' AND a.window_start >= now() - INTERVAL '1 hour'
ORDER BY a.window_start DESC, t.asset_id, t.name;
```

```sql
SELECT * FROM analysis_watermark ORDER BY asset_id;
```

`flow_run_id` in a result is the id of the run that computed it, as shown in the UI. How a result, or a Measurement in its window, came about is explained in [where a Measurement comes from](../../docs/lineage.md#results-of-workflows).

### Which windows a run processes

| Setting (`WindowPolicy`) | Default | Meaning |
| --- | --- | --- |
| `length` | 5 minutes | Window `start <= time < end` on the source timestamp, aligned to the epoch |
| `settle` | 2 minutes | Wait after a window ends, so that in-flight Batches are stored |
| `lookback` | 1 hour | Windows before the watermark that every run recomputes |
| `initial` | 24 hours | How far back an Asset without a watermark starts |
| `max_new_windows` | 288 | New windows per Asset and run; the next run continues |

The watermark is the end of the last processed window that held Measurements, per Asset.

- **Workflows were down.** The next run continues from the watermark. Runs that became due in the meantime may still start; they skip an Asset that is being processed, or only repeat the lookback.
- **Ingestion was down.** The watermark does not move while no Measurements arrive, however long that takes. When buffered Batches are stored, the next runs process the delayed windows.
- **Late Measurements** are picked up as long as their window is inside the lookback. Older ones need a backfill.
- **Retries.** A lost connection or a timeout is retried twice; a missing privilege, a missing migration or bad input fails at once. One Asset's failure does not stop the others but fails the run.
- **Repeats and overlaps** are safe. A window's results are replaced and its watermark is moved in one transaction, under a lock taken before the window is read. A scheduled run skips an Asset that another scheduled run is processing.
- **Changing `length`** starts a new series next to the old one. Change `VERSION` in the flow file when you change the statistics.

### Backfill

```bash
docker compose -f deploy/docker-compose.yml exec workflow-runner prefect deployment run "outlier-summary-backfill/manual" -p start=2026-12-20T00:00:00Z -p end=2026-12-21T00:00:00Z -p asset_id=Pump01
```

Leave out `asset_id` for all Assets. Both times need an offset or `Z`. Every closed window that overlaps the interval is recomputed, and the watermark stays where it is. A start beyond the 30-day raw retention is rejected. A window without Measurements keeps its earlier result.

## Add a flow

Put a Python file into `deploy/workflows/flows/`. The file name must not start with `_`, and the file defines `deployments()`:

```python
from datetime import datetime, timedelta, timezone

from prefect import flow
from telemetrix_query import connect
from telemetrix_workflows import connection_settings


@flow(name="tank-level", log_prints=True)
def tank_level(minutes: int = 10):
    end = datetime.now(timezone.utc)
    with connect(connection_settings()) as client:
        levels = [m.value for m in client.iter_measurements(end - timedelta(minutes=minutes), end,
                                                            asset_id="Tank01", tags="Level")]
    print(f"{len(levels)} Level Measurements")


def deployments():
    return [tank_level.to_deployment("every-10-minutes", cron="*/10 * * * *")]
```

Then restart the runner:

```bash
docker compose -f deploy/docker-compose.yml --profile workflows restart workflow-runner
```

A file that cannot be loaded is skipped and named in the runner's log; the other flows keep working:

```bash
docker compose -f deploy/docker-compose.yml --profile workflows logs workflow-runner
```

Flows are trusted code. They run with a login that can read telemetry and write only the two analysis tables.

**Schedules.** Prefect resumes a deployment whenever the runner starts, so a schedule paused in the UI is active again after a restart. To disable one permanently, remove `cron` from the flow file.

**Add a dependency.** Add a pinned line to `requirements.txt` and rebuild with the start command above. A package that conflicts with the pinned Prefect version fails the build.

## Stop, restart and clean up

```bash
docker compose -f deploy/docker-compose.yml --profile workflows stop workflow-runner prefect-server
```

The start command brings the bundle back with its history. A run that was active when the runner was killed may still be shown as running; it does not block later runs, and you can cancel it in the UI. Avoid Prefect's `concurrency_limit` on your own scheduled flows: a killed run can keep its slot and stop the schedule (ADR-0023).

Prefect keeps run history, logs, deployments and schedules in SQLite in the volume `prefect-data`. The telemetry database holds only the two analysis tables. `docker compose down -v` deletes **both** volumes: telemetry and run history. To delete only the run history:

```bash
docker compose -f deploy/docker-compose.yml --profile workflows rm --stop --force workflow-runner prefect-server
```

```bash
docker volume rm telemetrix_prefect-data
```

To remove the results as well, run this as the `telemetry` owner:

```sql
DROP TABLE tag_window_analysis, analysis_watermark;
DROP ROLE workflows;
DROP ROLE telemetrix_analysis_writer;
```

## Develop

```bash
python -m pip install ./sdk/python "./deploy/workflows[test]"
```

```bash
python -m pytest deploy/workflows/tests/unit
```

The unit tests need Python 3.11 to 3.14 and no Docker. `deploy/workflows/tests/integration` runs the same code against a disposable TimescaleDB and needs Docker. The flow tests start a temporary Prefect server.

`scripts/Test-M12Workflows.ps1` builds and starts the whole bundle in its own Compose project, follows this README and kills the runner during a run. It needs Docker and the free ports 4200 and 5432. CI runs all of them.

Prefect is pinned to the same version in `pyproject.toml`, `Dockerfile` and `deploy/docker-compose.yml`; a test keeps them equal.
