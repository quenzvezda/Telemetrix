"""Read-only queries over Telemetrix telemetry stored in TimescaleDB.

    from telemetrix_query import connect, Quality

    with connect() as client:  # TELEMETRIX_DATABASE_URL or PG* variables
        page = client.measurements("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z",
                                   asset_id="Pump01", qualities=Quality.BAD)
"""

from .client import READER_ROLE, TelemetrixClient, connect
from .errors import (ClientClosedError, ConnectionFailedError, FeatureUnavailableError, InsecureRoleWarning,
                     InvalidCursorError, MeasurementNotFoundError, PermissionDeniedError, QueryCancelledError,
                     QueryTimeoutError, SchemaMismatchError, TelemetrixQueryError)
from .models import (Asset, Capabilities, Definition, DerivedSample, Disposition, Evidence, Gap, Line, Lineage,
                     Measurement, Page, Plant, Quality, ReplacedRun, Rollup, Run, SourceSample, Tag)
from .settings import ENV_DATABASE_URL, ENV_QUERY_TIMEOUT, ConnectionSettings

__version__ = "0.2.0"

SUPPORTED_SCHEMA = "deploy/sql/init.sql with optional migrations 001-004 and 007"
"""The database schema this release reads; see README "Compatibility"."""

__all__ = [
    "Asset", "Capabilities", "ClientClosedError", "ConnectionFailedError", "ConnectionSettings", "Definition",
    "DerivedSample", "Disposition", "ENV_DATABASE_URL", "ENV_QUERY_TIMEOUT", "Evidence", "FeatureUnavailableError",
    "Gap", "InsecureRoleWarning", "InvalidCursorError", "Line", "Lineage", "Measurement", "MeasurementNotFoundError",
    "Page", "PermissionDeniedError", "Plant", "Quality", "QueryCancelledError", "QueryTimeoutError", "READER_ROLE",
    "ReplacedRun", "Rollup", "Run", "SUPPORTED_SCHEMA", "SchemaMismatchError", "SourceSample", "Tag",
    "TelemetrixClient", "TelemetrixQueryError", "__version__", "connect",
]
