"""Serves the deployments of every flow file in a folder: `python -m telemetrix_workflows.serve flows`.

A flow file is a `*.py` file whose name does not start with `_` and that defines `deployments()`,
returning the result of one or more `flow.to_deployment(...)` calls.
"""

from __future__ import annotations

import importlib.util
import logging
import sys
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType

from prefect import serve
from prefect.deployments.runner import RunnerDeployment

from .settings import MissingSettingError, connection_settings

logger = logging.getLogger("telemetrix.workflows")


@dataclass
class Discovery:
    deployments: list[RunnerDeployment] = field(default_factory=list)
    failures: dict[str, str] = field(default_factory=dict)
    """File name and error of each file that could not be used."""


def load_file(path: Path) -> ModuleType:
    name = f"telemetrix_flow_{path.stem}"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        del sys.modules[name]
        raise
    return module


def discover(folder: Path) -> Discovery:
    """Load every flow file; one that fails is logged and does not affect the others."""
    if not folder.is_dir():
        raise NotADirectoryError(f"flow folder {folder} does not exist")
    found = Discovery()
    names: set[tuple[str, str]] = set()
    for path in sorted(folder.glob("*.py")):
        if path.name.startswith("_"):
            continue
        try:
            deployments = _deployments_of(load_file(path))
            for deployment in deployments:
                if (deployment.flow_name, deployment.name) in names:
                    raise ValueError(f"deployment {deployment.flow_name}/{deployment.name} is already defined "
                                     f"by another file")
        except (Exception, SystemExit) as error:
            logger.exception("Flow file %s was skipped", path.name)
            found.failures[path.name] = f"{type(error).__name__}: {error}"
            continue
        names.update((d.flow_name, d.name) for d in deployments)
        found.deployments.extend(deployments)
    return found


def _deployments_of(module: ModuleType) -> list[RunnerDeployment]:
    factory = getattr(module, "deployments", None)
    if not callable(factory):
        raise TypeError("the file does not define deployments()")
    deployments = list(factory())
    if not deployments or not all(isinstance(d, RunnerDeployment) for d in deployments):
        raise TypeError("deployments() must return at least one flow.to_deployment(...) result and nothing else")
    return deployments


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    arguments = sys.argv[1:] if argv is None else argv
    if len(arguments) != 1:
        logger.error("usage: python -m telemetrix_workflows.serve FLOW_FOLDER")
        return 2
    try:
        connection_settings()
        found = discover(Path(arguments[0]))
    except (MissingSettingError, NotADirectoryError) as error:
        logger.error("%s", error)
        return 1
    if not found.deployments:
        logger.error("No flow file in %s could be served", arguments[0])
        return 1
    for deployment in found.deployments:
        logger.info("Serving %s/%s", deployment.flow_name, deployment.name)
    # Schedules must survive a restart of this process.
    serve(*found.deployments, pause_on_shutdown=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
