"""The example flow with a temporary Prefect server and TimescaleDB."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from prefect.testing.utilities import prefect_test_harness

from telemetrix_workflows import window_at
from telemetrix_workflows.serve import load_file

pytestmark = pytest.mark.integration
FLOW_FILE = Path(__file__).resolve().parents[2] / "flows" / "outlier_summary.py"


@pytest.fixture(scope="module")
def prefect_server():
    with prefect_test_harness(server_startup_timeout=60):
        yield


@pytest.fixture
def flows(prefect_server, database, admin, monkeypatch):
    for name, value in database.environment().items():
        monkeypatch.setenv(name, value)
    module = load_file(FLOW_FILE)
    for name in ("list_assets", "summarise_new_windows", "recompute_windows"):
        monkeypatch.setattr(module, name, getattr(module, name).with_options(retry_delay_seconds=0))
    return module


@pytest.fixture
def window(admin):
    """A closed window that holds one Measurement of Pump01's MotorTemperature."""
    window = window_at(datetime.now(timezone.utc) - timedelta(minutes=20), timedelta(minutes=5))
    admin.execute("INSERT INTO measurement(time, tag_id, value, quality, batch_id) "
                  "VALUES (%s, 4, 50, 0, gen_random_uuid())", (window.start,))
    return window


def stored(admin):
    return admin.execute("SELECT tag_id, window_start, flow_run_id FROM tag_window_analysis").fetchall()


def test_scheduled_flow_stores_results_under_its_run_id(flows, admin, window):
    state = flows.outlier_summary(return_state=True)

    assert state.is_completed(), state.message
    assert stored(admin) == [(4, window.start, state.state_details.flow_run_id)]
    assert admin.execute("SELECT asset_id, processed_until FROM analysis_watermark").fetchall() == \
        [("Pump01", window.end)]


def test_backfill_flow_leaves_the_watermark_alone(flows, admin, window):
    state = flows.outlier_summary_backfill(window.start, window.end, "Pump01", return_state=True)

    assert state.is_completed(), state.message
    assert stored(admin) == [(4, window.start, state.state_details.flow_run_id)]
    assert admin.execute("SELECT count(*) FROM analysis_watermark").fetchone() == (0,)


@pytest.mark.parametrize(("start", "message"), [
    (datetime.now(timezone.utc) - timedelta(days=40), "earliest allowed start"),
    (datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=1), "no time zone"),
], ids=["beyond-retention", "naive"])
def test_rejected_backfill_writes_nothing(flows, admin, window, start, message):
    state = flows.outlier_summary_backfill(start, datetime.now(timezone.utc), return_state=True)

    assert state.is_failed()
    assert message in state.message
    assert stored(admin) == []


def test_unreachable_database_fails_the_run_without_showing_the_password(flows, database, monkeypatch):
    for name, value in database.environment(port=1).items():
        monkeypatch.setenv(name, value)

    state = flows.outlier_summary(return_state=True)

    assert state.is_failed()
    assert "port=1" in state.message
    assert database.workflows_password not in state.message
