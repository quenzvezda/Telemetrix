"""Typed results. Every timestamp is a timezone-aware UTC datetime."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from enum import IntEnum, StrEnum
from typing import Any, Generic, TypeVar
from uuid import UUID

T = TypeVar("T")


class Quality(IntEnum):
    """Whether a Measurement can be trusted; the stored `measurement.quality` code."""

    GOOD = 0
    UNCERTAIN = 1
    BAD = 2


@dataclass(frozen=True, slots=True)
class Plant:
    plant_id: str


@dataclass(frozen=True, slots=True)
class Line:
    plant_id: str
    line_id: str


@dataclass(frozen=True, slots=True)
class Asset:
    asset_id: str
    plant_id: str
    line_id: str
    asset_type: str


@dataclass(frozen=True, slots=True)
class Tag:
    tag_id: int
    plant_id: str
    line_id: str
    asset_id: str
    name: str
    unit: str | None
    min_valid: float | None
    max_valid: float | None
    derived_by: str | None
    """Transformation label that produces this derived Tag; None for raw Tags."""

    @property
    def is_derived(self) -> bool:
        return self.derived_by is not None


@dataclass(frozen=True, slots=True)
class Measurement:
    time: datetime
    """Source timestamp (ADR-0009)."""
    tag_id: int
    plant_id: str
    line_id: str
    asset_id: str
    tag: str
    unit: str | None
    value: float | None
    """None when the stored value is null; independent of `quality`."""
    quality: Quality
    batch_id: UUID
    ingested_at: datetime


@dataclass(frozen=True, slots=True)
class Rollup:
    """Summary of the Good Measurements of one Tag in the minute starting at `bucket`."""

    bucket: datetime
    tag_id: int
    plant_id: str
    line_id: str
    asset_id: str
    tag: str
    unit: str | None
    min_value: float | None
    max_value: float | None
    avg_value: float | None
    sample_count: int


@dataclass(frozen=True, slots=True)
class Gap:
    """A period without Samples because the Bridge lost its source connection."""

    event_id: UUID
    plant_id: str
    line_id: str
    asset_id: str
    endpoint: str
    start: datetime
    end: datetime
    reason: str | None
    occurred_at: datetime


class Disposition(StrEnum):
    """What a transformation decided about one of its input Samples."""

    UNCHANGED = "unchanged"
    MODIFIED = "modified"
    """A derived Sample was made from it."""
    FLAGGED = "flagged"
    REJECTED = "rejected"


class Evidence(StrEnum):
    """Whether the source Samples of a Measurement are known, and if not, why."""

    RECORDED = "recorded"
    EXPIRED = "expired"
    """The input of the run was dropped, like the Measurements of that time. Run and definition are still known."""
    FAILED = "failed"
    """The run failed and derived nothing. Its input is in the dead letter, as long as Kafka keeps that."""
    NOT_RECORDED = "not-recorded"
    """The run was stored before the database recorded lineage, or its record was deleted."""
    NOT_TRANSFORMED = "not-transformed"
    """No script received the Sample: its Batch has no label, scripting was off, or a replay stored it later."""


@dataclass(frozen=True, slots=True)
class SourceSample:
    """A Sample as the script received it. Unit and valid range are those of that moment."""

    index: int
    """Position in `Lineage.batch["samples"]`."""
    asset_id: str
    tag_id: int
    tag: str
    time: datetime
    """Source timestamp (ADR-0009)."""
    server_time: datetime
    value: float | None
    unit: str | None
    min_valid: float | None
    max_valid: float | None
    status_code: int
    """Raw OPC UA status code."""
    quality: Quality
    disposition: Disposition
    reason: str | None
    """Why the script flagged or rejected it."""

    @property
    def quality_from(self) -> str:
        """What decided `quality`: `status-code`, or `no-value` or `range` when that made it Bad."""
        severity = min(self.status_code >> 30, Quality.BAD)
        if severity == self.quality:
            return "status-code"
        return "no-value" if self.value is None else "range"


@dataclass(frozen=True, slots=True)
class DerivedSample:
    """A Sample that a script derived."""

    tag_id: int
    tag: str
    time: datetime
    value: float
    unit: str | None
    min_valid: float | None
    max_valid: float | None
    quality: Quality
    quality_from: str
    """The last stage that lowered `quality`: `flagged-input`, `script` or `range`; `inputs` when none did."""
    inputs: tuple[int, ...]
    """Positions in `Lineage.batch["samples"]` of the Samples it was made from."""


@dataclass(frozen=True, slots=True)
class ReplacedRun:
    """A failed run that an operator's replay replaced."""

    number: int
    script_version: str | None
    definition_id: str | None
    reason: str
    error: str | None
    calculated_at: datetime | None
    stored_at: datetime
    replay_id: UUID | None


@dataclass(frozen=True, slots=True)
class Run:
    """The stored execution of a transformation on one Batch."""

    batch_id: UUID
    label: str
    number: int
    """1, or higher when it replaced failed runs."""
    status: str
    """`succeeded` or `failed`."""
    reason: str | None
    error: str | None
    script_version: str | None
    """SHA-256 of the script; None when the label was not registered."""
    calculated_at: datetime | None
    """When the script was called."""
    stored_at: datetime
    replay_id: UUID | None
    """The replay that produced it; None for the live stream."""
    replaced: tuple[ReplacedRun, ...]


@dataclass(frozen=True, slots=True)
class Definition:
    """Everything besides the Batch that decided a run (ADR-0029)."""

    definition_id: str
    """SHA-256 of its content."""
    entry_point: str
    context: dict[str, Any]
    """The second argument of the script, exactly as it received it."""
    runtime: dict[str, Any]
    """`python`, `implementation`, `platform`, `packages` and the digest of the `runner`."""
    recorded_at: datetime
    """When the first run that used it was stored."""

    @property
    def parameters(self) -> dict[str, Any]:
        return self.context["parameters"]

    @property
    def contract_version(self) -> int:
        return self.context["contractVersion"]


@dataclass(frozen=True, slots=True)
class Lineage:
    """Where one Measurement comes from (docs/lineage.md)."""

    measurement: Measurement
    evidence: Evidence
    """`recorded`, or why `sources`, `outputs` and `batch` are empty."""
    run: Run | None
    definition: Definition | None
    """None for an unknown label and for a run from before migration 007."""
    script: str | None = field(repr=False)
    """Text of `run.script_version`; None when it was never recorded."""
    sources: tuple[SourceSample, ...]
    """The Samples a derived Measurement was made from. For a raw Measurement, its own Sample."""
    outputs: tuple[DerivedSample, ...]
    """For a derived Measurement, itself as the script produced it. For a raw one, what was made from its Sample."""
    batch: dict[str, Any] | None = field(repr=False)
    """The first argument of the script, exactly as it received it."""


@dataclass(frozen=True, slots=True)
class Page(Generic[T]):
    """At most `limit` items in query order; pass `next_cursor` to read the next page."""

    items: list[T]
    next_cursor: str | None

    @property
    def has_more(self) -> bool:
        return self.next_cursor is not None

    def __iter__(self) -> Iterator[T]:
        return iter(self.items)

    def __len__(self) -> int:
        return len(self.items)


@dataclass(frozen=True, slots=True)
class Capabilities:
    """What the connected database provides, detected at connect."""

    rollups: bool
    """`measurement_1m` exists (migration 001)."""
    gaps: bool
    """`plant_event` exists (migration 002)."""
    derived_tags: bool
    """`tag.derived_by` exists (migration 003)."""
    lineage: bool
    """The lineage tables exist (migration 007)."""
    can_write: bool
    """The login may insert Measurements; a reader login cannot."""
    server_version: str
    timescaledb_version: str | None
