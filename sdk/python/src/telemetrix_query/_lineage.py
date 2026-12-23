"""Turns the recorded documents of a run into the lineage of one Measurement (ADR-0030)."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from ._time import utc
from .models import (Definition, DerivedSample, Disposition, Evidence, Lineage, Measurement, Quality, ReplacedRun, Run,
                     SourceSample)


def build(measurement: Measurement, row: tuple[Any, ...]) -> Lineage:
    """`row` holds the columns of `_queries.lineage` after those of the Measurement."""
    (derived_by, label, number, status, reason, error, script_version, calculated_at, stored_at, replay_id, input_count,
     history, dispositions, definition_id, document, recorded_at, script, batch, output) = row
    run = definition = None
    if label is not None:
        run = Run(measurement.batch_id, label, number, status, reason, error, script_version, _utc(calculated_at),
                  utc(stored_at), replay_id, tuple(_replaced(item) for item in history or ()))
    if document is not None:
        definition = Definition(definition_id, document["entryPoint"], document["context"], document["runtime"],
                                utc(recorded_at))

    sources: tuple[SourceSample, ...] = ()
    outputs: tuple[DerivedSample, ...] = ()
    if batch is not None:
        derived = [_derived(item, output["tags"]) for item in output["samples"]]
        used = {index for item in derived for index in item.inputs}
        samples = [_source(item, batch["assetId"], output["tags"], used, dispositions or {}) for item in batch["samples"]]
        # The first match is the one that was stored: of two Samples with the same Tag and time the second is dropped.
        if derived_by is not None:
            outputs = tuple(item for item in derived if _is(item, measurement))[:1]
            sources = tuple(samples[index] for item in outputs for index in item.inputs)
        else:
            sources = tuple(item for item in samples if _is(item, measurement))[:1]
            outputs = tuple(item for item in derived if any(source.index in item.inputs for source in sources))

    if sources:
        evidence = Evidence.RECORDED
    elif run is None:
        # Something derived it, so a run without a record was deleted.
        evidence = Evidence.NOT_TRANSFORMED if derived_by is None else Evidence.NOT_RECORDED
    elif status == "failed":
        evidence = Evidence.FAILED
    elif derived_by is None and (batch is not None or input_count == 0):
        # The run is known, but this Sample was not part of its input.
        evidence = Evidence.NOT_TRANSFORMED
    else:
        evidence = Evidence.EXPIRED if definition is not None and batch is None else Evidence.NOT_RECORDED
    return Lineage(measurement, evidence, run, definition, script, sources, outputs, batch if sources else None)


def _is(sample: SourceSample | DerivedSample, measurement: Measurement) -> bool:
    return sample.tag_id == measurement.tag_id and sample.time == measurement.time


def _source(item: dict[str, Any], asset_id: str, tags: dict[str, Any], used: set[int],
            dispositions: dict[str, Any]) -> SourceSample:
    index = item["index"]
    disposition, reason = dispositions.get(str(index), (Disposition.MODIFIED if index in used else Disposition.UNCHANGED, None))
    return SourceSample(index, asset_id, tags[item["tag"]]["tagId"], item["tag"], _time(item["sourceTimestamp"]),
                        _time(item["serverTimestamp"]), _number(item["value"]), item["unit"], _number(item["minValid"]),
                        _number(item["maxValid"]), item["statusCode"], Quality[item["quality"].upper()],
                        Disposition(disposition), reason)


def _derived(item: dict[str, Any], tags: dict[str, Any]) -> DerivedSample:
    tag = tags[item["tag"]]
    return DerivedSample(tag["tagId"], item["tag"], _time(item["time"]), float(item["value"]), tag["unit"],
                         _number(tag["minValid"]), _number(tag["maxValid"]), Quality[item["quality"].upper()],
                         item["qualityFrom"], tuple(item["inputs"]))


def _replaced(item: dict[str, Any]) -> ReplacedRun:
    return ReplacedRun(item["run_number"], item["script_version"], item["definition_id"], item["reason"], item["error"],
                       _time(item["calculated_at"]) if item["calculated_at"] else None, _time(item["processed_at"]),
                       UUID(item["replay_id"]) if item["replay_id"] else None)


def _time(text: str) -> datetime:
    # Cuts the seventh digit off, as the database driver of the Transformer does.
    return utc(datetime.fromisoformat(text))


def _utc(value: datetime | None) -> datetime | None:
    return None if value is None else utc(value)


def _number(value: int | float | None) -> float | None:
    return None if value is None else float(value)
