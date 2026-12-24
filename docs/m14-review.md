# M14 review package: transformation lineage

Change: [`add-transformation-lineage`](../openspec/changes/add-transformation-lineage/) · Issue: [#13](https://github.com/quenzvezda/Telemetrix/issues/13) · Branch: `m14-add-transformation-lineage`

From one derived Measurement you can now see its Batch, its source Samples, the script version with its text, and the parameters, and you can calculate it again. On 2026-12-23 the reviewer accepted the agent's recommendation for the four decisions marked below; the others followed from them and are the part most worth challenging. M14 was built on a machine without Docker, so everything that needs a container is verified in CI. Final acceptance and archival remain the reviewer's.

## 1. Decisions to review

| Question in the issue | Chosen | ADR | Main alternative rejected |
| --- | --- | --- | --- |
| Script artifact and its retention | **Reviewer:** the text of every version, without a time limit | [0029](adr/0029-record-what-ran-by-content-digest.md) | Digest only, text in Git |
| Parameters, environment, digests | One definition per distinct script, parameters, outputs, contract version and Python runtime, named by the digest of its exact text | 0029 | A copy on every run |
| Sensitive parameters | Stored as they are and readable by every reader login; scripts and parameters must not hold secrets | 0029 | Marking and hiding them |
| Input retention | **Reviewer:** the complete input of each succeeded run for 30 days, like its Measurements | [0030](adr/0030-keep-the-evidence-of-a-run-with-its-measurements.md) | Links to raw Measurements only |
| Transaction boundary | One transaction for Measurements, run, definition and evidence | 0030 | — |
| Attempt, version and stored output | Lineage starts at the stored Measurement's own Batch. Runs cannot be updated. **Reviewer:** a failed run that a replay replaces is kept | 0030 | Overwriting it, as M13 did |
| Query path | `lineage()` in the Query SDK. Repeating a calculation is an example, because it runs program text from the database | [0031](adr/0031-read-lineage-through-the-query-sdk.md) | A command of the Transformer |
| Workflow results of issue #9 | **Reviewer:** not part of this model | 0031 | The same tables |

Four things change even if nobody reads lineage:

- With scripting enabled, the Transformer needs migration 007 and refuses to start without it. **Apply it before you deploy.** With scripting disabled, the default, nothing changes.
- A transformed Batch stores one row more, about 2.2 kB at default settings.
- A script whose error or reason held a NUL character or invalid Unicode made the Transformer repeat that Batch forever, and live Batches behind it waited. Such a run is now recorded as failed. This bug is older than M14 and was found while testing it. A NUL character in `parameters` stops the start with a message.
- A Tag with an infinite limit in its valid range had the same effect. Scripts now receive `null` for it.

## 2. What to read

- `deploy/sql/migrations/007_transformation_lineage.sql`: once applied to a database you keep, a correction needs a new migration.
- `src/Telemetrix.Transformer/Storage/MeasurementWriter.cs`: everything that is written together, and how a failed run moves to the history.
- `src/Telemetrix.Transformer/Scripting/TransformationDefinition.cs`, `RunEvidence.cs` and the changes in `TransformationEngine.cs`: what is recorded.
- `sdk/python/src/telemetrix_query/_lineage.py`: how the source Samples of a Measurement are found, and when they are reported missing.
- `sdk/python/examples/explain_measurement.py`: the explanation, and the part that runs the stored script.
- [docs/lineage.md](lineage.md): the guide.

## 3. Acceptance criteria of issue #13

| Criterion | Shown by |
| --- | --- |
| A converted or normalized Measurement leads to its Batch, Samples, label, version and parameters | `ConvertedValueAndHeldOutlierLeadToTheirSamplesVersionAndParameters`, `test_held_outlier_leads_to_its_sample_script_and_parameters` |
| Examples explain an outlier and a Celsius-to-Fahrenheit value with source identity and units | [guide](lineage.md#explain-a-measurement), `test_examples_explain_and_repeat_an_outlier`, `test_examples_explain_and_repeat_a_conversion`, job `lineage-review` |
| Two script versions stay apart; a replay does not overwrite or misattribute | `ScriptVersionsAndParametersStayApartAndRunsShareADefinition`, `SampleThatTwoBatchesHoldKeepsTheLineageOfTheOneThatWasStored`, `RunsThatAReplayReplacedStayOnRecordInOrder` |
| Crash and retry keep output and lineage consistent; attempts are tracked | `StopAroundTheCommitNeverMixesMeasurementsAndLineage`, `DatabaseThatRefusesTheMeasurementsKeepsNoLineageAndTheRetryStoresBoth`, and with a real Kafka `CrashAndScriptChangeNeitherDuplicateNorMixDerivedResults`, `FixedScriptFinishesAFailedTransformation` |
| Retained input supports a reproduction example; expired input is reported | [guide](lineage.md#calculate-it-again), `test_examples_report_expired_input_and_calculate_nothing`, `test_missing_evidence_says_why`, `ExpiredEvidenceIsDroppedAndTheRunStays` |
| Reviewed migration SQL with documented retention, access and query behavior | migration 007, [guide](lineage.md#retention-and-size), `ShellRunnerAppliesAllMigrationsTwiceOnAnExistingDatabase`, `ReaderRoleMayOnlySelectIncludingTablesAddedLater` |

## 4. Automated evidence

[CI run 52](https://github.com/quenzvezda/Telemetrix/actions/runs/51382177209) on commit `4f187ba`: all eleven checks passed. The first run on the pull request failed because `CrashAndScriptChangeNeitherDuplicateNorMixDerivedResults` had an ambiguous join in its own query. Only that query had to change.

| Job | What it shows |
| --- | --- |
| `build-test` | Release build with zero warnings, the unit tests, and the integration tests on a real Kafka and TimescaleDB. Eleven of them are new: both examples from Batch to source Sample, two script versions, a stop before and after the storage commit, a refused transaction, two Batches with the same Sample, a run that was deleted by hand, replaced runs in order, unusual input, a database without migration 007, expired evidence, and the cost of lineage. The crash and replay tests check the lineage as well. All migrations apply twice, and the reader role can read the new tables |
| `python-sdk` on Python 3.11 and 3.13 | `lineage()` from the installed wheel: converted, held and raw values, every reason for missing evidence, a replaced run, a missing migration, a reader that cannot delete lineage, and the example with and without `--reproduce` |
| `lineage-review` | `scripts/Test-M14Lineage.ps1`: image build, the refused start without migration 007, set-up from the guide, both examples with the calculation repeated, a second script version, the documented SQL, refused changes, expired input, no password in the log |
| `replay-review`, `delivery-review`, `edge-review`, `workflows-review`, `python-workflows` | What earlier milestones built still works. The workflows run with version 0.2 of the SDK |

| Measured | Result |
| --- | --- |
| Storing 500 raw and 500 derived Samples, median of 100 runs on the development machine with PostgreSQL 17.5 compiled to WebAssembly | 25.1 ms with lineage, 21.0 ms without. On TimescaleDB, `build-test` fails when the median exceeds 100 ms or lineage adds more than 25 ms; the summary page of the run shows the times to those who are signed in |
| Transforming 500 Samples on the development machine, p95 of 200 runs | 7.8 ms for `celsius-to-fahrenheit`, 6.2 ms for `pump-cleaning` (6.8 and 5.6 ms in M10) |

## 5. Manual checks

These need Docker and the running pipeline, and take about 15 minutes. Run them from the repository root in PowerShell, in the order given.

### 5.1 Set up

Follow [Set up](lineage.md#set-up) in the guide. If the transformations are not enabled yet, add this to `deploy/.env`:

```text
TRANSFORMATIONS_ENABLED=true
PUMP01_TRANSFORMATION=pump-cleaning
TANK01_TRANSFORMATION=celsius-to-fahrenheit
```

```powershell
docker compose -f deploy/docker-compose.yml --profile pipeline up -d --build bridge transformer
```

The login for the SDK is described in its [README](../sdk/python/README.md#database-access). In the window you use for the checks:

```powershell
$env:TELEMETRIX_DATABASE_URL = "postgresql://analyst@localhost:5432/telemetry"
$env:PGPASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host -AsSecureString "Password of analyst")).Password
```

### 5.2 A converted value

```powershell
python sdk/python/examples/explain_measurement.py --asset Tank01 --tag TemperatureF --reproduce
```

Expected: the value in degF, one source Sample `Tank01 Temperature` in degC at the same time, the parameters `{"sourceUnit": "degC", "suffix": "F"}`, and `Reproduced: ... the same as stored`. If your Python differs from the one in the container, a line says so. Note the time in the first line; it is needed in 5.4.

### 5.3 An outlier

In UaExpert, call `TripPump` in `Objects/Plant01/Line01/Simulation`. The flow drops from about 50 to 0, which is a valid value but too large a step. Wait ten seconds:

```powershell
python sdk/python/examples/explain_measurement.py --asset Pump01 --tag FlowRateClean --quality uncertain --reproduce
```

Expected: `Quality UNCERTAIN: the script flagged a source Sample`, and a source Sample `Pump01 FlowRate = 0 m3/h, GOOD` that is `flagged` with the step as the reason. If the pump stopped exactly between two Batches, no Measurement is found; call `StartPump`, wait ten seconds, and trip it again. Call `StartPump` at the end.

### 5.4 Two script versions

In `deploy/transformations/celsius_to_fahrenheit.py`, change `* 9 / 5 + 32` to `* 9 / 5 + 33`, then restart the Transformer and wait ten seconds:

```powershell
docker compose -f deploy/docker-compose.yml --profile pipeline restart transformer
```

```powershell
python sdk/python/examples/explain_measurement.py --asset Tank01 --tag TemperatureF --reproduce
```

```powershell
python sdk/python/examples/explain_measurement.py --asset Tank01 --tag TemperatureF --reproduce --at "TIME FROM 5.2"
```

Expected: the new Measurement names another script version. The earlier one still names its own version, and its calculation still gives the value of that time, although that script is no longer on disk. Undo the change and restart the Transformer again.

### 5.5 Nothing can be changed

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "UPDATE transformation_run SET script_version = 'sha256:0'"
```

Expected: `ERROR:  a recorded transformation run is never changed`.

### 5.6 Expired input

This deletes the evidence recorded so far, as the retention job does after 30 days. Measurements stay.

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "SELECT drop_chunks('transformation_evidence', older_than => now() + INTERVAL '30 days')"
```

```powershell
python sdk/python/examples/explain_measurement.py --asset Tank01 --tag TemperatureF --reproduce --at "TIME FROM 5.2"
```

Expected: script and parameters are still shown, the source Samples `expired`, and `Not reproduced`.

### 5.7 A replaced run (only if you use replay)

Do check 4.7 of the [M13 review](m13-review.md#47-a-failing-script-only-if-you-use-python-transformations), then explain a derived Measurement of the replayed Batch. Expected: `run 2 succeeded` and below it `replaced run 1, script-error` with the earlier script version.

## 6. Known limitations

- Runs, unlike evidence, have no retention policy: about 9 MB a day for each transformed Asset. The guide shows how to delete old ones.
- Raw status codes are kept only for Batches that a script transformed.
- Runs from before migration 007 have a script version but no parameters and no source Samples.
- `lineage()` explains one Measurement per call and reads the complete input of its Batch.
- Libraries outside Python, files and clocks that a script uses are not recorded.
- There is no page; issue #10 can read the same tables.
