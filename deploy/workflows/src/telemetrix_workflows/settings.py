"""Database settings of the runner, taken from the environment (NFR-10)."""

from __future__ import annotations

import os
from collections.abc import Mapping

from telemetrix_query import ENV_DATABASE_URL, ConnectionSettings

ENV_PASSWORD = "WORKFLOWS_DB_PASSWORD"


class MissingSettingError(RuntimeError):
    """A required environment variable is absent or empty."""


def connection_settings(environ: Mapping[str, str] | None = None) -> ConnectionSettings:
    """Settings for `telemetrix_query.connect` and `ResultStore.open`, as the workflow login."""
    environ = os.environ if environ is None else environ
    for name in (ENV_DATABASE_URL, ENV_PASSWORD):
        # Compose passes an unset variable as an empty string.
        if not environ.get(name, "").strip():
            raise MissingSettingError(
                f"{name} is not set; create the workflow login and set it as described in deploy/workflows/README.md")
    return ConnectionSettings.from_env(environ, password=environ[ENV_PASSWORD],
                                       application_name="telemetrix-workflows")
