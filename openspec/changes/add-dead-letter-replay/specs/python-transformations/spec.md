# Spec Delta

## MODIFIED Requirements

### Requirement: Permanent failures are recorded
Unknown labels, script exceptions, timeouts, worker crashes, malformed output and Tag conflicts SHALL be recorded as failed runs with a reason and error while the raw Measurements are stored. The Samples given to the script SHALL be dead-lettered with reason `transformation-failed` before the offset is committed (FR-28, FR-73, NFR-01, ADR-0028).

#### Scenario: Script exception
- **WHEN** the selected script raises an exception
- **THEN** the raw Measurements are stored, the run has status `failed`, reason `script-error` and the error text, and the next Batch is processed

#### Scenario: Timeout
- **WHEN** a script runs longer than the configured timeout
- **THEN** the worker is killed, the run is recorded with reason `timeout`, and the next Batch is transformed by a restarted worker

#### Scenario: Unknown label
- **WHEN** scripting is enabled and a Batch is labeled with an unregistered label
- **THEN** its raw Measurements are stored and the run is recorded with reason `unknown-label`

#### Scenario: Failure is dead-lettered
- **WHEN** a transformation of a Batch with a known and an unknown Tag fails
- **THEN** `plant.telemetry.dlq` holds one dead letter with scope `transformation`, the known Samples, the label and the failure, and one with scope `samples` and the unknown Samples

### Requirement: Idempotent replay of transformed Batches
A Batch with an existing run row SHALL NOT be transformed again, so redelivery and script-version changes neither duplicate nor mix derived results; per-Asset order and source timestamps SHALL be preserved. The one exception is an operator's replay of a dead letter with scope `batch` or `transformation`: it SHALL transform the Batch when its recorded run failed, and the new run SHALL replace the failed one, which had stored no output. Samples replayed with scope `samples` SHALL NOT be transformed (FR-73, NFR-01, NFR-03, NFR-05, ADR-0028).

#### Scenario: Replay after a script change
- **WHEN** a transformed Batch is consumed again after the transformer restarts with a changed script
- **THEN** the Measurement count, derived values and run row, including its script version, are unchanged

#### Scenario: Failed run finished by a replay
- **WHEN** a script fails for a Batch, the script is fixed, the transformer restarts and the operator replays the dead letter
- **THEN** the derived Measurements are stored, the run row shows `succeeded` with the new script version, and the raw Measurements are not duplicated

#### Scenario: Succeeded run is final
- **WHEN** an operator replays a dead letter whose Batch already has a succeeded run
- **THEN** the run row and derived Measurements are unchanged
