"""Checks of the Compose profile that need no Docker."""

import re
from pathlib import Path

import pytest
import yaml

DEPLOY = Path(__file__).resolve().parents[3]
SERVICES = {"prefect-server", "workflow-runner"}


@pytest.fixture(scope="module")
def compose():
    return yaml.safe_load((DEPLOY / "docker-compose.yml").read_text(encoding="utf-8"))


def test_one_prefect_version_everywhere(compose):
    dockerfile = (DEPLOY / "workflows" / "Dockerfile").read_text(encoding="utf-8")
    pyproject = (DEPLOY / "workflows" / "pyproject.toml").read_text(encoding="utf-8")
    image = compose["services"]["prefect-server"]["image"]

    assert f"FROM {image}\n" in dockerfile
    assert re.search(r'"prefect==([\d.]+)"', pyproject)[1] == re.search(r":([\d.]+)-python", image)[1]


def test_nothing_depends_on_the_optional_services(compose):
    services = compose["services"]
    assert {name for name, s in services.items() if "workflows" in s.get("profiles", [])} == SERVICES
    for name in SERVICES:
        assert services[name]["profiles"] == ["workflows"]
    for name in services.keys() - SERVICES:
        assert not SERVICES & set(services[name].get("depends_on", []))


def test_default_stack_needs_no_workflow_setting():
    # Compose interpolates the whole file, so `${VAR:?}` or `${VAR}` here would affect every user.
    text = (DEPLOY / "docker-compose.yml").read_text(encoding="utf-8")

    assert re.findall(r"\$\{WORKFLOWS_[^}]*\}", text) == ["${WORKFLOWS_DB_PASSWORD:-}"]


def test_ui_is_reachable_from_the_local_machine_only(compose):
    assert compose["services"]["prefect-server"]["ports"] == ["127.0.0.1:4200:4200"]


def test_flows_are_mounted_read_only(compose):
    assert compose["services"]["workflow-runner"]["volumes"] == ["./workflows/flows:/workflows/flows:ro"]
