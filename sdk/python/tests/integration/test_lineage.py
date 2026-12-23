import subprocess
import sys
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest

from telemetrix_query import (Disposition, Evidence, FeatureUnavailableError, InsecureRoleWarning,
                              MeasurementNotFoundError, Quality, connect)

from ..recorded import CLEANING, CONVERSION, FLOW, FLOW_CLEAN, TEMPERATURE, TEMPERATURE_F
from .conftest import FIRST_DAY
from .test_examples import EXAMPLES

pytestmark = pytest.mark.integration
DAY = FIRST_DAY.date()
CLEANED, CONVERTED = CLEANING.moved_to(DAY), CONVERSION.moved_to(DAY)
# Days of their own for runs whose record is incomplete.
EXPIRED, OLD, CHANGED, REPLACED = (CONVERSION.moved_to(DAY + timedelta(days=n)) for n in range(1, 5))
PLAIN = datetime.combine(DAY, datetime.min.time(), timezone.utc)


@pytest.fixture(scope="module")
def recorded(database):
    with database.admin("lineage") as admin:
        for tag_id, asset, name, unit, low, high, label in (
                (FLOW_CLEAN, "Pump01", "FlowRateClean", "m3/h", 0, 80, "pump-cleaning"),
                (FLOW_CLEAN + 1, "Pump01", "DischargePressureClean", "bar", 0, 8, "pump-cleaning"),
                (TEMPERATURE_F, "Tank01", "TemperatureF", "degF", -4, 176, "celsius-to-fahrenheit")):
            admin.execute("INSERT INTO tag(tag_id, asset_id, name, unit, min_valid, max_valid, derived_by) "
                          "VALUES (%s, %s, %s, %s, %s, %s, %s)", (tag_id, asset, name, unit, low, high, label))
        for run in (CLEANED, CONVERTED, EXPIRED):
            run.store(admin)
        # The same run, but the stored script calculates something else, as if it had read a clock.
        CHANGED.with_script(CHANGED.script.replace("+ 32", "+ 33")).store(admin)
        REPLACED.store(admin, run_number=2, replay_id=uuid4())
        admin.execute("INSERT INTO transformation_run_history(batch_id, label, run_number, script_version, reason, error, input_count, "
                      "duration_ms, processed_at) VALUES (%s, %s, 1, 'sha256:broken', 'script-error', 'KeyError', 3, 1, now())",
                      (REPLACED.batch_id, REPLACED.label))
        admin.execute("DELETE FROM transformation_evidence WHERE batch_id = %s", (EXPIRED.batch_id,))
        admin.execute("INSERT INTO transformation_run(batch_id, label, asset_id, script_version, status, input_count, unchanged_count, "
                      "modified_count, flagged_count, rejected_count, output_count, duration_ms) "
                      "VALUES (%s, %s, 'Tank01', %s, 'succeeded', 1, 0, 1, 0, 0, 1, 1)", (OLD.batch_id, OLD.label, OLD.version))
        failed = uuid4()
        admin.execute("INSERT INTO transformation_run(batch_id, label, asset_id, status, reason, error, input_count, unchanged_count, "
                      "modified_count, flagged_count, rejected_count, output_count, duration_ms) "
                      "VALUES (%s, 'made-up', 'Tank01', 'failed', 'unknown-label', '', 1, 1, 0, 0, 0, 0, 1)", (failed,))
        for time, tag_id, batch in ((OLD.at(0), TEMPERATURE_F, OLD.batch_id), (PLAIN, TEMPERATURE, failed),
                                    (PLAIN, FLOW, uuid4()), (PLAIN + timedelta(seconds=1), FLOW, CLEANED.batch_id)):
            admin.execute("INSERT INTO measurement(time, tag_id, value, quality, batch_id) VALUES (%s, %s, 1, 0, %s)", (time, tag_id, batch))


@pytest.fixture
def client(database, recorded):
    with connect(database.settings(dbname="lineage")) as client:
        yield client


def test_held_outlier_leads_to_its_sample_script_and_parameters(client):
    [held] = client.measurements(CLEANED.at(2), CLEANED.at(3), asset_id="Pump01", tags="FlowRateClean")

    lineage = client.lineage(held.tag_id, held.time)

    assert lineage.measurement == held
    assert (held.value, held.quality, held.batch_id, lineage.evidence) == (52.0, Quality.UNCERTAIN, CLEANED.batch_id, Evidence.RECORDED)
    [source] = lineage.sources
    assert (source.asset_id, source.tag, source.time, source.value, source.unit, source.quality, source.status_code) == \
        ("Pump01", "FlowRate", CLEANED.at(2), 79.0, "m3/h", Quality.GOOD, 0)
    assert (source.disposition, source.reason) == (Disposition.FLAGGED, "step +27 exceeds 15; held 52")
    assert lineage.outputs[0].quality_from == "flagged-input"
    assert (lineage.run.label, lineage.run.script_version, lineage.script) == ("pump-cleaning", CLEANING.version, CLEANING.script)
    assert (lineage.definition.definition_id, lineage.definition.context) == (CLEANING.definition_id, CLEANING.definition["context"])
    assert (lineage.batch, lineage.run.calculated_at) == (CLEANED.input, CLEANED.start)


def test_raw_measurement_shows_what_the_script_did_with_its_sample(client):
    lineage = client.lineage(FLOW, CLEANED.at(2))

    assert (lineage.measurement.value, lineage.measurement.tag) == (79.0, "FlowRate")
    assert [(s.disposition, s.value) for s in lineage.sources] == [(Disposition.FLAGGED, 79.0)]
    assert [(o.tag, o.value, o.quality) for o in lineage.outputs] == [("FlowRateClean", 52.0, Quality.UNCERTAIN)]


@pytest.mark.parametrize("tag_id, time, evidence, has_run, has_definition", [
    (TEMPERATURE_F, EXPIRED.at(0), Evidence.EXPIRED, True, True),
    (TEMPERATURE_F, OLD.at(0), Evidence.NOT_RECORDED, True, False),
    (TEMPERATURE, PLAIN, Evidence.FAILED, True, False),
    (FLOW, PLAIN, Evidence.NOT_TRANSFORMED, False, False),
    # Of a transformed Batch, but stored by a later replay: the script never saw it.
    (FLOW, PLAIN + timedelta(seconds=1), Evidence.NOT_TRANSFORMED, True, True)])
def test_missing_evidence_says_why(client, tag_id, time, evidence, has_run, has_definition):
    lineage = client.lineage(tag_id, time)

    assert (lineage.evidence, lineage.run is not None, lineage.definition is not None) == (evidence, has_run, has_definition)
    assert (lineage.sources, lineage.outputs, lineage.batch) == ((), (), None)


def test_text_of_an_old_run_is_known_once_its_version_ran_again(client):
    assert client.lineage(TEMPERATURE_F, OLD.at(0)).script == CONVERSION.script


def test_replaced_run_is_listed_behind_the_one_that_counts(client):
    run = client.lineage(TEMPERATURE_F, REPLACED.at(0)).run

    assert (run.number, run.status, run.replay_id is not None) == (2, "succeeded", True)
    assert [(item.number, item.script_version, item.reason, item.error) for item in run.replaced] == [(1, "sha256:broken", "script-error", "KeyError")]


def test_measurement_that_does_not_exist_is_an_error_of_its_own(client):
    with pytest.raises(MeasurementNotFoundError, match="dropped after 30 days"):
        client.lineage(FLOW, CLEANED.at(1) + timedelta(microseconds=1))


def test_reader_cannot_change_lineage(database, recorded):
    settings = database.settings(dbname="lineage")
    with psycopg.connect(settings.conninfo, password=settings.password, autocommit=True) as connection:
        for table in ("transformation_script", "transformation_definition", "transformation_run", "transformation_run_history",
                      "transformation_evidence"):
            assert connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] >= 1
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute(f"DELETE FROM {table}")


def test_database_without_the_migration_names_it(database):
    with pytest.warns(InsecureRoleWarning):  # the bare database has no reader role
        client = connect(database.settings("postgres", dbname="bare"))
    with client:
        assert client.capabilities.lineage is False
        with pytest.raises(FeatureUnavailableError, match="007_transformation_lineage.sql"):
            client.lineage(FLOW, PLAIN)


@pytest.fixture
def explain(database, recorded, monkeypatch):
    monkeypatch.setenv("TELEMETRIX_DATABASE_URL", f"postgresql://sdk_reader@{database.host}:{database.port}/lineage")
    monkeypatch.setenv("PGPASSWORD", database.reader_password)

    def run(asset, tag, time, *options):
        result = subprocess.run([sys.executable, str(EXAMPLES / "explain_measurement.py"), "--asset", asset, "--tag", tag,
                                 "--at", time.isoformat(), *options], capture_output=True, text=True, timeout=60)
        assert result.stderr == ""
        return result.returncode, result.stdout
    return run


def test_examples_explain_and_repeat_an_outlier(explain):
    code, text = explain("Pump01", "FlowRateClean", CLEANED.at(2), "--reproduce")

    assert code == 0
    assert text.startswith(f"Pump01 FlowRateClean = 52 m3/h, UNCERTAIN at {CLEANED.at(2).isoformat()}\n")
    assert f"  Script {CLEANING.version}\n" in text and '"FlowRate": {"output": "FlowRateClean", "maxStep": 15}' in text
    assert "  Quality UNCERTAIN: the script flagged a source Sample\n" in text
    assert (f"    Pump01 FlowRate = 79 m3/h, GOOD at {CLEANED.at(2).isoformat()}, status 0x00000000: flagged, "
            "step +27 exceeds 15; held 52\n") in text
    assert "  Reproduced: 52 m3/h, UNCERTAIN, the same as stored\n" in text
    assert "    package numpy: recorded 2.1.3, here not installed\n" in text


@pytest.mark.parametrize("second, value, quality, source", [
    (0, "77 degF", "GOOD", "25 degC, GOOD"), (1, "71.06 degF", "GOOD", "21.7 degC, GOOD"), (2, "212 degF", "BAD", "100 degC, BAD")])
def test_examples_explain_and_repeat_a_conversion(explain, second, value, quality, source):
    code, text = explain("Tank01", "TemperatureF", CONVERTED.at(second), "--reproduce")

    assert code == 0
    assert f"Tank01 TemperatureF = {value}, {quality} at" in text and f"    Tank01 Temperature = {source} at" in text
    assert '  Parameters {"sourceUnit": "degC", "suffix": "F"}\n' in text
    assert f"  Reproduced: {value}, {quality}, the same as stored\n" in text


def test_examples_find_a_measurement_by_quality(explain):
    assert explain("Pump01", "FlowRateClean", CLEANED.at(2), "--quality", "uncertain")[0] == 0

    code, text = explain("Pump01", "FlowRateClean", CLEANED.at(2), "--quality", "bad")

    assert (code, text) == (1, f"No bad Measurement of Pump01 FlowRateClean at {CLEANED.at(2).isoformat()}\n")


def test_examples_report_another_result(explain):
    code, text = explain("Tank01", "TemperatureF", CHANGED.at(0), "--reproduce")

    assert code == 1
    assert "  Not the same: 78.0 GOOD, stored is 77.0 GOOD\n" in text


def test_examples_report_expired_input_and_calculate_nothing(explain):
    code, text = explain("Tank01", "TemperatureF", EXPIRED.at(0), "--reproduce")

    assert code == 1
    assert f"  Script {CONVERSION.version}\n" in text
    assert "  Source Samples: the input of this run has expired; it is kept for 30 days\n" in text
    assert "  Not reproduced: the input of this run has expired" in text


def test_examples_explain_a_raw_measurement(explain):
    code, text = explain("Pump01", "FlowRate", CLEANED.at(6))

    assert code == 0
    assert "  Quality BAD: the value is outside the valid range of the Tag\n" in text
    assert "status 0x00000000: rejected, bad quality (status or range)\n" in text
    code, text = explain("Pump01", "FlowRate", PLAIN)
    assert "  Source Samples: none; no script received this Sample, so its raw status code was not kept\n" in text
