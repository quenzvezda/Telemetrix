from datetime import timedelta
from uuid import UUID

import pytest

from telemetrix_query import Disposition, Evidence, Measurement, Quality
from telemetrix_query import _queries as q
from telemetrix_query._lineage import build

from ..recorded import CLEANING, CONVERSION, FLOW, FLOW_CLEAN, T0, TEMPERATURE_F, digest

# The outlier: 79 after 52, and the 52 that the script held instead.
OUTLIER = CLEANING.at(2)
STORED = T0 + timedelta(seconds=9)


def measurement(tag_id, time, value=None, quality=Quality.GOOD):
    return Measurement(time, tag_id, "Plant01", "Line01", "Pump01", "FlowRate", "m3/h", value, quality, CLEANING.batch_id, STORED)


def recorded(derived_by=None, run=CLEANING, **changes):
    """The columns after those of the Measurement, in the order of _queries.lineage."""
    row = {"derived_by": derived_by, "label": run.label, "number": 1, "status": "succeeded", "reason": None, "error": None,
           "script_version": run.version, "calculated_at": T0 + timedelta(seconds=8), "stored_at": STORED, "replay_id": None,
           "input_count": 7, "history": None,
           "dispositions": {str(index): [kind, reason] for index, kind, reason in run.dispositions},
           "definition_id": run.definition_id, "document": run.definition, "recorded_at": STORED, "script": run.script,
           "input": run.input, "output": run.output}
    assert not changes.keys() - row.keys()
    return tuple({**row, **changes}.values())


def test_held_outlier_leads_to_the_flagged_sample_and_the_script():
    lineage = build(measurement(FLOW_CLEAN, OUTLIER, 52.0, Quality.UNCERTAIN), recorded("pump-cleaning"))

    assert lineage.evidence is Evidence.RECORDED
    [source] = lineage.sources
    assert (source.asset_id, source.tag_id, source.tag, source.time, source.value, source.unit) == \
        ("Pump01", FLOW, "FlowRate", OUTLIER, 79.0, "m3/h")
    assert (source.quality, source.quality_from, source.status_code) == (Quality.GOOD, "status-code", 0)
    assert (source.disposition, source.reason) == (Disposition.FLAGGED, "step +27 exceeds 15; held 52")
    [output] = lineage.outputs
    assert (output.tag, output.value, output.quality, output.quality_from) == \
        ("FlowRateClean", 52.0, Quality.UNCERTAIN, "flagged-input")
    assert (lineage.run.label, lineage.run.number, lineage.run.script_version) == ("pump-cleaning", 1, CLEANING.version)
    assert lineage.definition.parameters["tags"]["FlowRate"] == {"output": "FlowRateClean", "maxStep": 15}
    assert (lineage.definition.entry_point, lineage.definition.contract_version) == ("transform", 1)
    assert lineage.definition.runtime["packages"] == {"numpy": "2.1.3"}
    assert lineage.script == CLEANING.script
    assert lineage.batch["samples"][source.index]["value"] == 79
    # Three times that must not be confused: measured, calculated, stored.
    assert source.time < lineage.run.calculated_at < lineage.run.stored_at


@pytest.mark.parametrize("index, tag_id, disposition, quality, quality_from, outputs", [
    (0, FLOW, Disposition.MODIFIED, Quality.GOOD, "status-code", ["FlowRateClean"]),
    (2, FLOW, Disposition.FLAGGED, Quality.GOOD, "status-code", ["FlowRateClean"]),
    (3, 1, Disposition.UNCHANGED, Quality.GOOD, "status-code", []),
    (4, FLOW, Disposition.REJECTED, Quality.BAD, "status-code", []),
    (5, 3, Disposition.MODIFIED, Quality.UNCERTAIN, "status-code", ["DischargePressureClean"]),
    (6, FLOW, Disposition.REJECTED, Quality.BAD, "range", [])])
def test_raw_measurement_shows_what_the_script_did_with_it(index, tag_id, disposition, quality, quality_from, outputs):
    time = OUTLIER if index == 2 else T0 + timedelta(seconds=index)

    lineage = build(measurement(tag_id, time), recorded())

    [sample] = lineage.sources
    assert (sample.index, sample.disposition, sample.quality, sample.quality_from) == (index, disposition, quality, quality_from)
    assert [output.tag for output in lineage.outputs] == outputs


def test_missing_value_makes_a_good_sample_bad():
    samples = [{**CLEANING.input["samples"][0], "value": None, "quality": "bad"}]

    [sample] = build(measurement(FLOW, T0), recorded(input={**CLEANING.input, "samples": samples},
                                                     output={"samples": [], "tags": CLEANING.output["tags"]})).sources

    assert (sample.value, sample.quality_from) == (None, "no-value")


def test_output_with_several_inputs_names_all_of_them():
    output = {**CLEANING.output, "samples": [{**CLEANING.output["samples"][0], "inputs": [1, 5]}]}

    lineage = build(measurement(FLOW_CLEAN, T0), recorded("pump-cleaning", output=output))

    assert [(source.index, source.tag) for source in lineage.sources] == [(1, "FlowRate"), (5, "DischargePressure")]


def test_converted_value_leads_to_the_celsius_sample():
    lineage = build(measurement(TEMPERATURE_F, CONVERSION.at(0), 77.0), recorded("celsius-to-fahrenheit", CONVERSION))

    [source], [output] = lineage.sources, lineage.outputs
    assert (source.tag, source.value, source.unit, source.disposition) == ("Temperature", 25.0, "degC", Disposition.MODIFIED)
    assert (output.tag, output.value, output.unit, output.quality_from) == ("TemperatureF", 77.0, "degF", "inputs")
    assert lineage.definition.parameters == {"sourceUnit": "degC", "suffix": "F"}


@pytest.mark.parametrize("run", [CLEANING, CONVERSION])
def test_recorded_text_is_the_one_its_version_names(run):
    assert run.version == digest(run.script)


NOTHING = {"input": None, "output": None}
NO_RUN = dict.fromkeys(("label", "number", "status", "script_version", "calculated_at", "stored_at", "input_count",
                        "dispositions", "definition_id", "document", "recorded_at", "script", "input", "output"))
FAILED = {**NOTHING, "status": "failed", "reason": "timeout", "error": "too slow", "dispositions": None}


@pytest.mark.parametrize("derived_by, changes, evidence", [
    ("pump-cleaning", NOTHING, Evidence.EXPIRED),
    (None, NOTHING, Evidence.EXPIRED),
    ("pump-cleaning", {**NOTHING, "definition_id": None, "document": None, "script": None}, Evidence.NOT_RECORDED),
    ("pump-cleaning", NO_RUN, Evidence.NOT_RECORDED),
    (None, FAILED, Evidence.FAILED),
    (None, NO_RUN, Evidence.NOT_TRANSFORMED),
    (None, {**NOTHING, "input_count": 0}, Evidence.NOT_TRANSFORMED)])
def test_missing_evidence_says_why(derived_by, changes, evidence):
    lineage = build(measurement(FLOW_CLEAN if derived_by else FLOW, OUTLIER), recorded(derived_by, **changes))

    assert lineage.evidence is evidence
    assert (lineage.sources, lineage.outputs, lineage.batch) == ((), (), None)
    assert (lineage.run is None) == (changes is NO_RUN)


def test_sample_that_a_replay_stored_later_was_not_transformed():
    lineage = build(measurement(99, OUTLIER), recorded())

    assert (lineage.evidence, lineage.run.label) == (Evidence.NOT_TRANSFORMED, "pump-cleaning")


def test_replaced_runs_are_listed_in_order():
    replay = UUID("00000000-0000-0000-0000-00000000000a")
    history = [{"run_number": 1, "script_version": "sha256:a", "definition_id": "sha256:d", "reason": "script-error",
                "error": "KeyError", "calculated_at": None, "processed_at": "2026-12-23T08:00:09.5+00:00", "replay_id": None},
               {"run_number": 2, "script_version": None, "definition_id": None, "reason": "unknown-label", "error": "",
                "calculated_at": "2026-12-23T08:30:00+00:00", "processed_at": "2026-12-23T08:30:01+00:00", "replay_id": str(replay)}]

    run = build(measurement(FLOW_CLEAN, OUTLIER), recorded("pump-cleaning", number=3, replay_id=replay, history=history)).run

    assert (run.number, run.replay_id) == (3, replay)
    assert [(item.number, item.reason, item.replay_id) for item in run.replaced] == [(1, "script-error", None), (2, "unknown-label", replay)]
    assert run.replaced[0].calculated_at is None and run.replaced[0].stored_at == T0 + timedelta(seconds=9.5)


def test_repr_leaves_the_long_texts_out():
    text = repr(build(measurement(FLOW_CLEAN, OUTLIER), recorded("pump-cleaning")))

    assert "def transform" not in text and "opc.tcp" not in text


def test_lineage_is_one_parameterised_statement():
    sql, params = q.lineage(FLOW_CLEAN, OUTLIER)

    assert params == {"tag_id": FLOW_CLEAN, "time": OUTLIER}
    assert sql.count("%(") == 2 and ";" not in sql
