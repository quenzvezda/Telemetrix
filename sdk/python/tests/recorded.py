"""Runs as the Transformer records them, one per shipped example that the documentation explains.

RecordedRunTests.cs of the Transformer checks recorded_runs.json against what it writes.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import psycopg

T0 = datetime(2026, 12, 23, 8, tzinfo=timezone.utc)
FLOW, FLOW_CLEAN, TEMPERATURE, TEMPERATURE_F = 2, 12, 7, 14
QUALITY = {"good": 0, "uncertain": 1, "bad": 2}


def digest(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


@dataclass(frozen=True)
class RecordedRun:
    script: str
    definition: dict[str, Any]
    input: dict[str, Any]
    output: dict[str, Any]
    dispositions: list[list[Any]]
    start: datetime = T0

    @property
    def batch_id(self) -> UUID:
        return UUID(self.input["batchId"])

    @property
    def label(self) -> str:
        return self.definition["context"]["label"]

    @property
    def version(self) -> str:
        return self.definition["context"]["version"]

    @property
    def definition_id(self) -> str:
        return digest(json.dumps(self.definition))

    def at(self, second: int) -> datetime:
        """Time of the Sample at that position; the third one has microseconds."""
        return self.start + timedelta(seconds=second, microseconds=123456 if second == 2 else 0)

    def moved_to(self, day: date) -> RecordedRun:
        """Another Batch with the same Samples on another day."""
        old, new = f"{self.start:%Y-%m-%d}T", f"{day:%Y-%m-%d}T"
        moved = {name: json.loads(json.dumps(getattr(self, name)).replace(old, new)) for name in ("input", "output")}
        moved["input"]["batchId"] = str(uuid4())
        return replace(self, start=datetime.combine(day, self.start.timetz()), **moved)

    def with_script(self, script: str) -> RecordedRun:
        definition = json.loads(json.dumps(self.definition))
        definition["context"]["version"] = digest(script)
        return replace(self, script=script, definition=definition)

    def store(self, admin: psycopg.Connection, *, calculated_at: datetime | None = None, run_number: int = 1,
              replay_id: UUID | None = None) -> None:
        """What MeasurementWriter.cs writes for the Batch, in the same order."""
        tags = self.output["tags"]
        with admin.transaction():
            admin.execute("INSERT INTO transformation_script(script_version, source) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                          (self.version, self.script))
            admin.execute("INSERT INTO transformation_definition(definition_id, document) VALUES (%s, %s::json) ON CONFLICT DO NOTHING",
                          (self.definition_id, json.dumps(self.definition)))
            admin.execute(
                "INSERT INTO transformation_run(batch_id, label, asset_id, script_version, definition_id, status, input_count, "
                "unchanged_count, modified_count, flagged_count, rejected_count, output_count, duration_ms, calculated_at, run_number, "
                "replay_id) VALUES (%s, %s, %s, %s, %s, 'succeeded', %s, %s, 0, 0, 0, %s, 1, %s, %s, %s)",
                (self.batch_id, self.label, self.input["assetId"], self.version, self.definition_id, len(self.input["samples"]),
                 len(self.input["samples"]), len(self.output["samples"]), calculated_at or self.start, run_number, replay_id))
            rows = [(datetime.fromisoformat(s["sourceTimestamp"]), s) for s in self.input["samples"]]
            rows += [(datetime.fromisoformat(s["time"]), s) for s in self.output["samples"]]
            for time, sample in rows:
                admin.execute("INSERT INTO measurement(time, tag_id, value, quality, batch_id) VALUES (%s, %s, %s, %s, %s) "
                              "ON CONFLICT DO NOTHING", (time, tags[sample["tag"]]["tagId"], sample["value"],
                                                         QUALITY[sample["quality"]], self.batch_id))
            for index, disposition, reason in self.dispositions:
                sample = self.input["samples"][index]
                admin.execute("INSERT INTO sample_disposition VALUES (%s, %s, %s, %s, %s, %s, %s)",
                              (self.batch_id, self.label, index, tags[sample["tag"]]["tagId"],
                               datetime.fromisoformat(sample["sourceTimestamp"]), disposition, reason))
            admin.execute("INSERT INTO transformation_evidence VALUES (%s, %s, %s, %s::json, %s::json)",
                          (max(time for time, _ in rows), self.batch_id, self.label, json.dumps(self.input), json.dumps(self.output)))


_RUNS = json.loads((Path(__file__).parent / "recorded_runs.json").read_text(encoding="utf-8"))
CLEANING = RecordedRun(**_RUNS["pump-cleaning"])
CONVERSION = RecordedRun(**_RUNS["celsius-to-fahrenheit"])
