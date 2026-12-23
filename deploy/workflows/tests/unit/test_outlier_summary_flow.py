"""The example flow against a temporary Prefect server, with the database replaced."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pytest
from prefect.client.schemas.objects import StateType
from prefect.states import Failed
from prefect.testing.utilities import prefect_test_harness

from telemetrix_query import ConnectionFailedError, PermissionDeniedError, QueryTimeoutError, SchemaMismatchError
from telemetrix_workflows import AssetReport
from telemetrix_workflows.serve import load_file

FLOW_FILE = Path(__file__).resolve().parents[2] / "flows" / "outlier_summary.py"


@pytest.fixture(scope="module")
def prefect_server():
    with prefect_test_harness(server_startup_timeout=60):
        yield


@pytest.fixture
def module(monkeypatch):
    module = load_file(FLOW_FILE)
    for name in ("list_assets", "summarise_new_windows", "recompute_windows"):
        monkeypatch.setattr(module, name, getattr(module, name).with_options(retry_delay_seconds=0))

    class Client:
        def assets(self):
            return [type("Asset", (), {"asset_id": a}) for a in ("Pump01", "Tank01")]

    @contextmanager
    def connect(_settings):
        yield Client()

    @contextmanager
    def open_database(_run_id):
        yield None, None

    monkeypatch.setattr(module, "connection_settings", lambda: None)
    monkeypatch.setattr(module, "connect", connect)
    monkeypatch.setattr(module, "open_database", open_database)
    return module


@pytest.mark.parametrize(("error", "expected"), [
    (ConnectionFailedError("x"), True),
    (QueryTimeoutError("x"), True),
    (psycopg.OperationalError("x"), True),
    (psycopg.errors.LockNotAvailable("x"), True),
    (PermissionDeniedError("x"), False),
    (psycopg.errors.InsufficientPrivilege("x"), False),
    (SchemaMismatchError("x"), False),
    (ValueError("x"), False),
])
def test_only_connection_errors_and_timeouts_are_retried(module, error, expected):
    assert module.is_transient(None, None, Failed(data=error)) is expected


def test_lost_connection_is_retried(prefect_server, module, monkeypatch):
    attempts = []

    def process(_telemetry, _store, asset_id, _now, _policy):
        attempts.append(asset_id)
        if len(attempts) == 1:
            raise ConnectionFailedError("connection lost")
        return AssetReport(asset_id)

    monkeypatch.setattr(module, "process_asset", process)

    assert module.outlier_summary(return_state=True).is_completed()
    assert attempts == ["Pump01", "Pump01", "Tank01"]


def test_failing_asset_fails_the_run_but_not_the_other_asset(prefect_server, module, monkeypatch):
    attempts = []

    def process(_telemetry, _store, asset_id, _now, _policy):
        attempts.append(asset_id)
        if asset_id == "Pump01":
            raise PermissionDeniedError("permission denied")
        return AssetReport(asset_id)

    monkeypatch.setattr(module, "process_asset", process)

    state = module.outlier_summary(return_state=True)

    assert state.type is StateType.FAILED
    assert "failed for Pump01" in state.message
    assert attempts == ["Pump01", "Tank01"]


def test_backfill_recomputes_one_asset(prefect_server, module, monkeypatch):
    calls = []

    def backfill(_telemetry, _store, asset_id, windows):
        calls.append((asset_id, len(windows)))
        return AssetReport(asset_id)

    monkeypatch.setattr(module, "backfill_asset", backfill)
    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)

    state = module.outlier_summary_backfill(end - timedelta(hours=1), end, "Tank01", return_state=True)

    assert state.is_completed()
    assert calls == [("Tank01", 12)]


@pytest.mark.parametrize(("start", "asset_id", "message"), [
    ("2020-01-01T00:00:00Z", None, "raw retention"),
    ("2020-01-01T00:00:00", None, "no time zone"),
    (None, "Pump99", "unknown Asset 'Pump99'"),
])
def test_invalid_backfill_fails_before_writing(prefect_server, module, monkeypatch, start, asset_id, message):
    monkeypatch.setattr(module, "backfill_asset", lambda *_: pytest.fail("nothing may be written"))
    end = datetime.now(timezone.utc) - timedelta(hours=1)

    state = module.outlier_summary_backfill(start or end - timedelta(hours=1), end, asset_id, return_state=True)

    assert state.type is StateType.FAILED
    assert message in state.message
