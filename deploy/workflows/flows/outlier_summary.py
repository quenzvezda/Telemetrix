"""Outlier and Quality summary per Tag and five-minute window of stored Measurements.

`outlier-summary/scheduled` follows new telemetry; `outlier-summary-backfill/manual` recomputes an
interval you choose. Results are in the table `tag_window_analysis`. See deploy/workflows/README.md.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from uuid import UUID

import psycopg
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact
from prefect.cache_policies import NO_CACHE
from prefect.client.schemas.objects import State, TaskRun
from prefect.runtime import flow_run
from telemetrix_query import ConnectionFailedError, QueryTimeoutError, TelemetrixClient, connect

from telemetrix_workflows import (AssetReport, ResultStore, Window, WindowPolicy, backfill_asset, backfill_windows,
                                  connection_settings, process_asset)

ANALYSIS = "outlier-summary"
VERSION = "1"  # Change it whenever the statistics change; it is stored with every result.
POLICY = WindowPolicy()


@contextmanager
def open_database(run_id: UUID) -> Iterator[tuple[TelemetrixClient, ResultStore]]:
    settings = connection_settings()
    with connect(settings) as telemetry, ResultStore.open(
            settings, analysis=ANALYSIS, version=VERSION, run_id=run_id, length=POLICY.length) as store:
        yield telemetry, store


def is_transient(_task: object, _run: TaskRun, state: State) -> bool:
    """Retry lost connections and timeouts, not bad input, missing privileges or a missing migration."""
    return isinstance(state.data, (ConnectionFailedError, QueryTimeoutError, psycopg.OperationalError))


database_task = task(retries=2, retry_delay_seconds=[5, 30], retry_condition_fn=is_transient, cache_policy=NO_CACHE)


@database_task
def list_assets() -> list[str]:
    with connect(connection_settings()) as telemetry:
        return [asset.asset_id for asset in telemetry.assets()]


@database_task
def summarise_new_windows(asset_id: str, now: datetime, run_id: UUID) -> AssetReport:
    with open_database(run_id) as (telemetry, store):
        return process_asset(telemetry, store, asset_id, now, POLICY)


@database_task
def recompute_windows(asset_id: str, windows: list[Window], run_id: UUID) -> AssetReport:
    with open_database(run_id) as (telemetry, store):
        return backfill_asset(telemetry, store, asset_id, windows)


@flow(name="outlier-summary")
def outlier_summary() -> None:
    """Summarise the windows that closed since the last run, and recompute the last hour before them."""
    now, run_id = datetime.now(timezone.utc), UUID(str(flow_run.id))
    _for_each_asset(list_assets(), lambda asset_id: summarise_new_windows(asset_id, now, run_id, return_state=True))


@flow(name="outlier-summary-backfill")
def outlier_summary_backfill(start: datetime, end: datetime, asset_id: str | None = None) -> None:
    """Recompute the windows that overlap start <= time < end. Give both times with an offset or Z."""
    windows = backfill_windows(start, end, datetime.now(timezone.utc), POLICY)
    if not windows:
        get_run_logger().warning("No window in this interval has closed yet; nothing to do")
        return
    get_run_logger().info("Recomputing %d windows from %s to %s", len(windows), windows[0].start, windows[-1].end)
    assets, run_id = list_assets(), UUID(str(flow_run.id))
    if asset_id is not None:
        if asset_id not in assets:
            raise ValueError(f"unknown Asset {asset_id!r}; known Assets: {', '.join(assets)}")
        assets = [asset_id]
    _for_each_asset(assets, lambda asset: recompute_windows(asset, windows, run_id, return_state=True))


def _for_each_asset(assets: list[str], run: Callable[[str], State]) -> None:
    """One Asset's failure does not stop the others, but it does fail the run."""
    reports, failed = [], []
    for asset_id in assets:
        state = run(asset_id)
        if state.is_completed():
            reports.append(state.result())
        else:
            failed.append(asset_id)
    if reports:
        create_table_artifact(key="outlier-summary", description="Windows processed by this run", table=[
            {"asset": r.asset_id, "new windows": r.new, "recomputed": r.recomputed, "empty": r.empty,
             "results": r.results, "outliers": r.outliers, "skipped": r.skipped,
             "watermark": r.watermark.isoformat() if r.watermark else "none"} for r in reports])
        for r in reports:
            if r.skipped:
                get_run_logger().warning("%s: skipped, another run is processing it", r.asset_id)
                continue
            get_run_logger().info("%s: %d new and %d recomputed windows, %d results, watermark %s",
                                  r.asset_id, r.new, r.recomputed, r.results, r.watermark)
    if failed:
        raise RuntimeError(f"failed for {', '.join(failed)}; see the task runs for the cause")


def deployments():
    return [
        # Two minutes after a window ends, when its settle delay has just passed.
        # No Prefect concurrency limit: a killed run would keep its slot and block the schedule (ADR-0023).
        outlier_summary.to_deployment("scheduled", cron="2-59/5 * * * *"),
        outlier_summary_backfill.to_deployment("manual"),
    ]
