# Spec Delta

## Purpose

Lets a user trace a stored Measurement back to the Batch, the Samples, the script version and the parameters it was made from, explain its value and Quality, and repeat the calculation while its input is kept.

## ADDED Requirements

### Requirement: Script text per version
The transformer SHALL store the text of every script version that produced a run, once per version, and keep it without a time limit. The database SHALL refuse a text that does not match its version (FR-80, ADR-0029).

#### Scenario: Script replaced on disk
- **WHEN** a script is edited, the transformer restarts and a new Batch is transformed
- **THEN** the texts of both versions are stored, and each run names its own version

#### Scenario: Stored text changed
- **WHEN** someone updates the stored text of a version
- **THEN** the database refuses the update

### Requirement: Definition shared by runs
Every run of a registered label SHALL name a definition that holds the entry point, the exact context argument (label, script version, contract version, parameters and declared outputs) and the Python runtime with its installed packages. A definition SHALL be identified by the digest of its content and stored once, however many runs use it (FR-80, ADR-0029).

#### Scenario: Many runs, one definition
- **WHEN** 100 Batches are transformed by the same deployment
- **THEN** 100 runs name the same definition and one definition is stored for them

#### Scenario: Only a parameter changes
- **WHEN** a parameter in the registry changes, the script does not, and the transformer restarts
- **THEN** new runs name a new definition with the new parameters, and earlier runs still name the old one

#### Scenario: Python upgraded
- **WHEN** the Python worker is started again with another Python or package version
- **THEN** the runs of that worker name a definition with that version

### Requirement: Evidence of a run
Every succeeded run SHALL store the input exactly as the script received it, with raw status codes, Quality, units and valid ranges, and for every output the inputs it was made from, its value and Quality, and what decided that Quality. This includes outputs with several inputs and inputs that no output used (FR-81, ADR-0030).

#### Scenario: Celsius to Fahrenheit
- **WHEN** `celsius-to-fahrenheit` derives `TemperatureF` 77 degF from `Temperature` 25 degC
- **THEN** the evidence names the `Temperature` Sample with its source timestamp, value 25, unit degC and status code as the input of that output

#### Scenario: Outlier held by the script
- **WHEN** `pump-cleaning` flags a jump of `FlowRate` and holds the previous value
- **THEN** the evidence shows the flagged Sample with its original value and Quality Good, the output with the held value and Quality Uncertain, and that the flagged input decided the Quality

#### Scenario: Output with two inputs
- **WHEN** a script derives one value from two Samples
- **THEN** the evidence of that output names both

#### Scenario: Unusual input
- **WHEN** the input holds a very large number or text that PostgreSQL cannot store as text, such as a NUL character in the endpoint
- **THEN** the Batch is stored and its evidence holds the input unchanged

### Requirement: Lineage commits with the Measurements
The definition, the run and its evidence SHALL be written in the transaction that stores the Measurements. A repeated delivery SHALL NOT add or change lineage (FR-81, NFR-01, NFR-03, ADR-0030).

#### Scenario: Crash before the commit
- **WHEN** the transformer stops before the storage transaction commits, and restarts with another script version
- **THEN** neither Measurements nor lineage of the first calculation exist, and Measurements, run and evidence all come from the second

#### Scenario: Crash after the commit
- **WHEN** the transformer stops after the storage transaction and before the offset commit, and restarts with another script version
- **THEN** the run, its definition and its evidence are those of the first calculation, and nothing is duplicated

### Requirement: Stored outputs keep their own lineage
The lineage of a Measurement SHALL be that of the Batch that stored it. A run whose output was already stored by another Batch SHALL NOT become the lineage of that Measurement (FR-81, ADR-0003, ADR-0030).

#### Scenario: Two Batches with the same Sample
- **WHEN** two Batches hold a Sample of the same Tag and source timestamp with different values, and different script versions transform them
- **THEN** the stored derived Measurement leads to the first Batch, its version and its input, and not to those of the second

### Requirement: Runs are never changed
The database SHALL refuse to change a recorded run. When a replay finishes a failed run, the failed run SHALL stay on record with its number, script version, definition, reason, error and time, and the new run SHALL name the replay that produced it (FR-82, ADR-0028, ADR-0030).

#### Scenario: Failed run finished by a replay
- **WHEN** a script fails for a Batch, the script is fixed and the operator replays the dead letter
- **THEN** the run is number 2 with the new version and the replay id, and run number 1 is on record with the old version and its error

#### Scenario: Replay fails again
- **WHEN** a replay is processed while the script still fails, and a later one succeeds
- **THEN** both failed runs are on record in order, and the succeeded one is number 3

#### Scenario: Update of a run
- **WHEN** someone updates the script version of a recorded run
- **THEN** the database refuses the update

### Requirement: Times are kept apart
Lineage SHALL distinguish the source timestamps of the Samples, the time the script ran, and the time the result was stored (FR-81, ADR-0009).

#### Scenario: Database down after the calculation
- **WHEN** a Batch is transformed and the database accepts it ten minutes later
- **THEN** the calculation time is ten minutes before the time it was stored, and the source timestamps are unchanged

### Requirement: Bounded lineage
Script text, parameters and package lists SHALL NOT be copied per run or per Measurement. Evidence SHALL be dropped after 30 days, like the Measurements it explains, while runs, definitions and scripts are kept (FR-80, FR-81, FR-32, ADR-0029, ADR-0030).

#### Scenario: Retention
- **WHEN** the retention job runs while evidence is older than 30 days
- **THEN** that evidence is dropped, and its run, definition and script remain

### Requirement: Lineage only with scripting
With scripting enabled, the transformer SHALL refuse to start without migration 007 and name it. With scripting disabled, or for a Batch without a label, nothing SHALL be recorded and the migration SHALL NOT be needed (FR-80, NFR-07).

#### Scenario: Migration missing
- **WHEN** the transformer starts with scripting enabled on a database with migration 003 but without 007
- **THEN** it stops with an error that names `007_transformation_lineage.sql`

#### Scenario: Scripting disabled
- **WHEN** a labeled Batch arrives while scripting is disabled on a database without migration 007
- **THEN** its Measurements are stored as before

### Requirement: Trace a Measurement
The Query SDK SHALL return the lineage of one Measurement, given its Tag id and time: the Measurement, its Batch, the run with its label, script version, times and replaced runs, the definition with parameters, runtime and script text, and its source Samples with value, unit, status code, Quality and disposition. For a raw Measurement of a transformed Batch it SHALL return the disposition of its Sample and the outputs made from it (FR-83, ADR-0031).

#### Scenario: Derived Measurement
- **WHEN** a consumer traces a `TemperatureF` Measurement
- **THEN** the result holds its `Temperature` source Sample in degC, the label, the script version and text, the parameters, and the Batch id

#### Scenario: Raw Measurement
- **WHEN** a consumer traces a `FlowRate` Measurement that the script flagged
- **THEN** the result holds its status code, the disposition `flagged` with the reason, and the derived Sample made from it

#### Scenario: Read-only login
- **WHEN** a login in `telemetrix_reader` traces a Measurement
- **THEN** it reads the lineage and cannot change it

### Requirement: Missing evidence is reported
The Query SDK SHALL say why source Samples are missing: the evidence has expired, the run failed, the run was stored before lineage was recorded, or the Sample was never transformed. It SHALL raise an error that names the migration when the database has no lineage, and a distinct error when no such Measurement exists (FR-83, ADR-0031).

#### Scenario: Evidence expired
- **WHEN** the evidence of a run has been dropped and its Measurement is still there
- **THEN** the lineage holds the run and the definition, no source Samples, and the state `expired`

#### Scenario: Run from an earlier version
- **WHEN** a run was stored before migration 007
- **THEN** the lineage holds the run with its script version, and the state `not-recorded`

#### Scenario: Batch without a label
- **WHEN** a consumer traces a Measurement of an unlabeled Batch
- **THEN** the lineage holds the Measurement and its Batch id, no run, and the state `not-transformed`

### Requirement: Repeat a calculation
The repository SHALL hold a documented example that explains a Measurement, runs the stored script again with the stored input and parameters, and says whether the result is the same. It SHALL name differences between the recorded and the local Python runtime, and SHALL refuse with a reason when the input or the script is missing (FR-83, ADR-0031).

#### Scenario: Same result
- **WHEN** the example repeats the calculation of a `TemperatureF` Measurement within the retention
- **THEN** it reports the same value and Quality

#### Scenario: Input expired
- **WHEN** the evidence has been dropped
- **THEN** the example says that the input has expired and calculates nothing
