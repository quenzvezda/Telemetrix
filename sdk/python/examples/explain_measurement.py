"""Explain where one Measurement comes from and, on request, calculate it again.

    python explain_measurement.py --asset Tank01 --tag TemperatureF
    python explain_measurement.py --asset Pump01 --tag FlowRateClean --quality uncertain --reproduce
    python explain_measurement.py --asset Tank01 --tag TemperatureF --at 2026-12-23T08:00:00Z

Without --at it takes the latest Measurement of the last hour. --reproduce runs the script that is stored in the
database on this computer, so use it only if you trust everyone who can deploy scripts to the Transformer.
Connection settings come from TELEMETRIX_DATABASE_URL and the PG* variables (see README).
"""

from __future__ import annotations

import argparse
import json
import platform
import sysconfig
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from importlib import metadata
from typing import Any

from telemetrix_query import (DerivedSample, Evidence, Lineage, Measurement, Quality, SourceSample, TelemetrixClient,
                              connect)

CONTRACT_VERSION = 1
QUALITY_FROM = {
    "status-code": "the status code of the source",
    "no-value": "the Sample has no value",
    "range": "the value is outside the valid range of the Tag",
    "inputs": "the worst Quality of its source Samples",
    "flagged-input": "the script flagged a source Sample",
    "script": "the script lowered it",
}
WITHOUT_SOURCES = {
    Evidence.EXPIRED: "the input of this run has expired; it is kept for 30 days",
    Evidence.FAILED: "the run failed and derived nothing; its input is in the dead letter while Kafka keeps it",
    Evidence.NOT_RECORDED: "not recorded; the run was stored before migration 007, or its record was deleted",
    Evidence.NOT_TRANSFORMED: "none; no script received this Sample, so its raw status code was not kept",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--asset", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--at", type=datetime.fromisoformat, help="ISO-8601 with offset; default the latest of the last hour")
    parser.add_argument("--quality", choices=[quality.name.lower() for quality in Quality], help="only a Measurement of this Quality")
    parser.add_argument("--reproduce", action="store_true", help="run the stored script again and compare the result")
    args = parser.parse_args(argv)

    with connect() as client:
        measurement = find(client, args.asset, args.tag, args.at, args.quality)
        if measurement is None:
            print(f"No {(args.quality + ' ') if args.quality else ''}Measurement of {args.asset} {args.tag} "
                  f"{'at ' + args.at.isoformat() if args.at else 'in the last hour'}")
            return 1
        lineage = client.lineage(measurement.tag_id, measurement.time)
    explain(lineage)
    return 0 if not args.reproduce or compare(lineage) else 1


def find(client: TelemetrixClient, asset: str, tag: str, at: datetime | None, quality: str | None) -> Measurement | None:
    """The Measurement at that time, or the latest of the last hour."""
    start, end = (at, at + timedelta(microseconds=1)) if at else (datetime.now(timezone.utc) - timedelta(hours=1), datetime.now(timezone.utc))
    found = None
    for found in client.iter_measurements(start, end, asset_id=asset, tags=tag, qualities=quality):
        pass
    return found


def explain(lineage: Lineage) -> None:
    m, run, definition = lineage.measurement, lineage.run, lineage.definition
    print(f"{m.asset_id} {m.tag} = {amount(m.value, m.unit)}, {m.quality.name} at {m.time.isoformat()}")
    print(f"  Batch {m.batch_id}, stored {m.ingested_at.isoformat()}")
    if run is not None:
        print(f"  Transformation {run.label}, run {run.number} {run.status}"
              + (f", calculated {run.calculated_at.isoformat()}" if run.calculated_at else "")
              + (f": {run.reason}" if run.reason else ""))
        for earlier in run.replaced:
            print(f"    replaced run {earlier.number}, {earlier.reason}, script {earlier.script_version}")
        print(f"  Script {run.script_version}")
    if definition is not None:
        print(f"  Parameters {json.dumps(definition.parameters)}")
        print(f"  Python {definition.runtime.get('python')} on {definition.runtime.get('platform')}")

    derived = lineage.outputs[0] if lineage.outputs and lineage.outputs[0].tag_id == m.tag_id else None
    decided_by = derived or (lineage.sources[0] if lineage.sources else None)
    if decided_by is not None:
        print(f"  Quality {m.quality.name}: {QUALITY_FROM[decided_by.quality_from]}")
    if derived is not None:
        print("  Made from")
        for source in lineage.sources:
            print(f"    {describe(source)}")
    elif lineage.sources:
        print(f"  Sample {describe(lineage.sources[0])}")
        for output in lineage.outputs:
            print(f"    made into {output.tag} = {amount(output.value, output.unit)}, {output.quality.name}")
    else:
        print(f"  Source Samples: {WITHOUT_SOURCES[lineage.evidence]}")


def describe(sample: SourceSample) -> str:
    return (f"{sample.asset_id} {sample.tag} = {amount(sample.value, sample.unit)}, {sample.quality.name} at "
            f"{sample.time.isoformat()}, status 0x{sample.status_code:08X}: {sample.disposition}"
            + (f", {sample.reason}" if sample.reason else ""))


def amount(value: float | None, unit: str | None) -> str:
    return "no value" if value is None else f"{value:.10g} {unit or ''}".rstrip()


def compare(lineage: Lineage) -> bool:
    """Print whether the calculation gives the stored value and Quality again."""
    m, definition = lineage.measurement, lineage.definition
    if lineage.evidence is not Evidence.RECORDED:
        print(f"  Not reproduced: {WITHOUT_SOURCES[lineage.evidence]}")
        return False
    if lineage.outputs[:1] == () or lineage.outputs[0].tag_id != m.tag_id:
        print("  Not reproduced: a raw Measurement is not calculated")
        return False
    if definition.contract_version != CONTRACT_VERSION:
        print(f"  Not reproduced: this example knows contract version {CONTRACT_VERSION}, not {definition.contract_version}")
        return False

    again = reproduce(lineage)
    same = again == (m.value, m.quality)
    if again is None:
        print("  Not the same: the script does not derive this Sample again")
    elif same:
        print(f"  Reproduced: {amount(again[0], m.unit)}, {again[1].name}, the same as stored")
    else:
        print(f"  Not the same: {again[0]!r} {again[1].name}, stored is {m.value!r} {m.quality.name}")
    for difference in runtime_differences(definition.runtime):
        print(f"    {difference}")
    return same


def reproduce(lineage: Lineage) -> tuple[float, Quality] | None:
    """Call the stored script with the stored arguments, and return value and Quality of the same output."""
    [output], definition = lineage.outputs, lineage.definition
    script: dict[str, Any] = {"__name__": "reproduced_transformation", "__file__": lineage.run.script_version}
    exec(compile(lineage.script, lineage.run.script_version, "exec"), script)
    # Copies, because a script may change its arguments.
    result = script[definition.entry_point](deepcopy(lineage.batch), deepcopy(definition.context))
    flagged = {item["index"] for item in result.get("dispositions") or () if item["disposition"] == "flagged"}
    for sample in result.get("samples") or ():
        if sample["tag"] == output.tag and datetime.fromisoformat(sample["sourceTimestamp"]) == output.time:
            return float(sample["value"]), derived_quality(sample, flagged, lineage.batch["samples"], output)
    return None


def derived_quality(sample: dict[str, Any], flagged: set[int], inputs: list[dict[str, Any]], output: DerivedSample) -> Quality:
    """The rule of contract version 1: every stage can only lower the Quality (docs/lineage.md)."""
    quality = max(Quality[inputs[index]["quality"].upper()] for index in sample["inputs"])
    if flagged.intersection(sample["inputs"]):
        quality = max(quality, Quality.UNCERTAIN)
    if sample.get("quality"):
        quality = max(quality, Quality[sample["quality"].upper()])
    below = output.min_valid is not None and sample["value"] < output.min_valid
    above = output.max_valid is not None and sample["value"] > output.max_valid
    return Quality.BAD if below or above else quality


def runtime_differences(recorded: dict[str, Any]) -> list[str]:
    """What differs from the Python that calculated the stored value. It can change a result, and usually does not."""
    here = {"python": platform.python_version(), "implementation": platform.python_implementation(),
            "platform": "-".join(part for part in (sysconfig.get_platform(), "".join(platform.libc_ver())) if part)}
    differences = [f"{name}: recorded {recorded.get(name)}, here {value}" for name, value in here.items()
                   if recorded.get(name) != value]
    for package, version in recorded.get("packages", {}).items():
        try:
            installed = metadata.version(package)
        except metadata.PackageNotFoundError:
            installed = "not installed"
        if installed != version:
            differences.append(f"package {package}: recorded {version}, here {installed}")
    return differences


if __name__ == "__main__":
    raise SystemExit(main())
