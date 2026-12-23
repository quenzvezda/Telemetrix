from pathlib import Path

import pytest

from telemetrix_workflows import serve

FLOWS = Path(__file__).resolve().parents[2] / "flows"
GOOD = """
from prefect import flow

@flow(name="{flow}")
def hello(): ...

def deployments():
    return [hello.to_deployment("{name}")]
"""


@pytest.fixture
def folder(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TELEMETRIX_DATABASE_URL", "postgresql://workflows@timescaledb/telemetry")
    monkeypatch.setenv("WORKFLOWS_DB_PASSWORD", "x")
    (tmp_path / "flows").mkdir()
    return tmp_path / "flows"


@pytest.fixture
def served(monkeypatch):
    calls = []
    monkeypatch.setattr(serve, "serve", lambda *deployments, **options: calls.append((deployments, options)))
    return calls


def write(folder: Path, name: str, text: str) -> None:
    (folder / name).write_text(text, encoding="utf-8")


def names(found: serve.Discovery) -> list[str]:
    return [f"{d.flow_name}/{d.name}" for d in found.deployments]


@pytest.mark.parametrize(("content", "error"), [
    ("def broken(:", "SyntaxError"),
    ("import a_package_nobody_installed", "ModuleNotFoundError"),
    ("raise SystemExit(3)", "SystemExit"),
    ("x = 1", "does not define deployments"),
    ("def deployments(): return []", "at least one"),
    ("def deployments(): return ['hello']", "nothing else"),
    ("def deployments(): raise KeyError('x')", "KeyError"),
])
def test_broken_file_is_logged_and_skipped(folder, caplog, content, error):
    write(folder, "broken.py", content)
    write(folder, "good.py", GOOD.format(flow="hello", name="manual"))

    found = serve.discover(folder)

    assert names(found) == ["hello/manual"]
    assert error in found.failures["broken.py"]
    assert "broken.py" in caplog.text


def test_private_and_other_files_are_ignored(folder):
    write(folder, "_shared.py", "raise RuntimeError")
    write(folder, "notes.txt", "raise RuntimeError")

    assert serve.discover(folder) == serve.Discovery()


def test_duplicate_deployment_is_reported(folder):
    write(folder, "a.py", GOOD.format(flow="hello", name="manual"))
    write(folder, "b.py", GOOD.format(flow="hello", name="manual"))

    found = serve.discover(folder)

    assert names(found) == ["hello/manual"]
    assert "already defined" in found.failures["b.py"]


def test_entrypoint_points_to_the_file(folder):
    write(folder, "good.py", GOOD.format(flow="hello", name="manual"))

    [deployment] = serve.discover(folder).deployments

    assert deployment.entrypoint.replace("\\", "/") == "flows/good.py:hello"


def test_example_flow_is_served(monkeypatch):
    monkeypatch.chdir(FLOWS.parent)
    found = serve.discover(FLOWS)

    assert found.failures == {}
    assert names(found) == ["outlier-summary/scheduled", "outlier-summary-backfill/manual"]
    scheduled, manual = found.deployments
    assert [s.schedule.cron for s in scheduled.schedules] == ["2-59/5 * * * *"]
    assert scheduled.concurrency_limit is None  # A killed run would keep the slot (ADR-0023).
    assert manual.schedules == []


def test_main_serves_and_keeps_schedules_on_shutdown(folder, served):
    write(folder, "good.py", GOOD.format(flow="hello", name="manual"))

    assert serve.main(["flows"]) == 0

    [(deployments, options)] = served
    assert [d.name for d in deployments] == ["manual"]
    assert options == {"pause_on_shutdown": False}


def test_main_stops_without_the_password(folder, served, caplog, monkeypatch):
    monkeypatch.setenv("WORKFLOWS_DB_PASSWORD", "")
    write(folder, "good.py", GOOD.format(flow="hello", name="manual"))

    assert serve.main(["flows"]) == 1
    assert "WORKFLOWS_DB_PASSWORD" in caplog.text
    assert served == []


@pytest.mark.parametrize("argument", ["flows", "missing"])
def test_main_stops_when_nothing_can_be_served(folder, served, argument):
    assert serve.main([argument]) == 1
    assert served == []
