# Spec Delta

## Purpose

Lets users schedule, run and observe Python analysis of telemetry after it has been stored, with repeatable results and without affecting ingestion.

## ADDED Requirements

### Requirement: Optional workflow bundle
The local environment SHALL provide an optional, documented command that starts a self-hosted orchestration server, its UI on `http://localhost:4200` and an environment that executes flows. The default startup command SHALL NOT start it, and the UI port SHALL be reachable only from the local machine (FR-60).

#### Scenario: Bundle started
- **WHEN** a user runs the documented command with the prerequisites in place
- **THEN** the UI opens on `http://localhost:4200` and lists the example flow's deployments as ready to run

#### Scenario: Default startup unchanged
- **WHEN** a user starts the stack without the workflow option and without any workflow setting in `deploy/.env`
- **THEN** the existing services start as before and no workflow service is created

### Requirement: Ingestion independent of workflows
Collection, transformation, storage and offset commits SHALL NOT depend on the workflow bundle being present, healthy or reachable (FR-60, NFR-01).

#### Scenario: Bundle stopped under load
- **WHEN** the workflow bundle is stopped while telemetry is flowing
- **THEN** new Measurements keep being stored without errors or growing consumer lag

### Requirement: Separate orchestration metadata
Run history, logs, deployments and schedules SHALL be persisted outside the telemetry database and SHALL survive a restart of the bundle (FR-60).

#### Scenario: Restart keeps history
- **WHEN** the bundle's containers are recreated without deleting volumes
- **THEN** earlier flow runs and their logs are still visible in the UI

#### Scenario: Telemetry database untouched
- **WHEN** the orchestration server has started and executed flows
- **THEN** the telemetry database contains no orchestration tables

### Requirement: User-provided flows
A user SHALL be able to add a flow by placing a Python file in the mounted flows folder and restarting the runner, and to add Python dependencies by listing them in a requirements file and rebuilding the runner image (FR-61).

#### Scenario: New flow file
- **WHEN** a user adds a valid flow file and restarts the runner
- **THEN** its deployment appears in the UI and can be run

#### Scenario: Broken flow file
- **WHEN** one flow file fails to load
- **THEN** the runner logs the file name and the error, and the deployments of the other files remain available

### Requirement: Manual and scheduled runs
Each deployment SHALL be runnable on demand and on a schedule, and the outcome and logs of successful and failed runs SHALL be visible in the UI (FR-61).

#### Scenario: Manual run
- **WHEN** a user starts the example deployment from the UI
- **THEN** the run completes and shows its logs and a summary of the windows it processed

#### Scenario: Failed run
- **WHEN** a run cannot reach the telemetry database after its retries
- **THEN** it is shown as failed with an error that names the cause and contains no password

#### Scenario: Schedule survives a runner restart
- **WHEN** the runner container restarts
- **THEN** scheduled runs continue without a manual step

### Requirement: Bounded reads of committed Measurements
The example flow SHALL read Measurements only through the Query SDK, in half-open UTC windows of fixed length aligned to the epoch, for one Asset at a time (FR-62, FR-51).

#### Scenario: Window boundaries
- **WHEN** Measurements exist exactly at a window's start and exactly at its end
- **THEN** the first counts towards that window and the second towards the next

### Requirement: Windowed outlier summary
For each Tag with Measurements in a window the example SHALL store the counts by Quality and of null values, the minimum, maximum, mean, median and median absolute deviation of Good values, and the number of Good values whose robust z-score exceeds a threshold. When a Tag has fewer than ten Good values or a median absolute deviation of zero, the outlier count SHALL be null rather than zero (FR-62).

#### Scenario: Outlier counted
- **WHEN** a window holds normally varying Good values and one Good value far outside them
- **THEN** the stored outlier count for that Tag is 1

#### Scenario: Not enough evidence
- **WHEN** a window holds fewer than ten Good values for a Tag, or all its Good values are equal
- **THEN** the outlier count is null and the other statistics are stored

#### Scenario: Bad values excluded from statistics
- **WHEN** a window holds Good values and one Bad value outside the Tag's range
- **THEN** the Bad value is counted as Bad and does not change the minimum, maximum, mean or median

### Requirement: Progress tracked per Asset
Scheduled runs SHALL process windows that ended at least a settle delay ago and SHALL record a watermark per Asset, equal to the end of the last processed window that held Measurements. Windows without Measurements at the end of the stored data SHALL NOT advance the watermark (FR-62).

#### Scenario: Recovery after workflow downtime
- **WHEN** the bundle was stopped for several windows while telemetry was stored, and then restarts
- **THEN** the following runs process every missed window up to the present

#### Scenario: Recovery after ingestion downtime
- **WHEN** ingestion stops for longer than the lookback and the buffered Batches are stored afterwards
- **THEN** the following scheduled runs process the delayed windows without a manual backfill

#### Scenario: First run
- **WHEN** no watermark exists for an Asset
- **THEN** processing starts a configured period before the present and older history is left to a backfill

### Requirement: Late Measurements within the lookback
Each scheduled run SHALL recompute the windows inside a configured lookback before the Asset's watermark. Measurements stored later for older windows SHALL be covered by a documented backfill (FR-62).

#### Scenario: Late Measurement
- **WHEN** a Measurement is stored for an already processed window inside the lookback
- **THEN** the next run updates that window's result to include it

### Requirement: Repeated runs have no duplicate effects
A result SHALL be identified by analysis, Tag, window start and window length, and repeating a window SHALL replace its result. A window's results and the watermark advance SHALL be committed together, and concurrent runs of one window SHALL NOT replace a result with one computed from older data (FR-62).

#### Scenario: Retry after a crash
- **WHEN** a run is killed between windows and the flow runs again
- **THEN** every window has exactly one result per Tag and no window is skipped

#### Scenario: Overlapping runs
- **WHEN** a backfill and a scheduled run process the same window at the same time
- **THEN** one result per Tag remains and it reflects the Measurements visible to the run that computed it last

### Requirement: Explicit backfill
A user SHALL be able to recompute a chosen UTC interval, optionally for one Asset, without changing any watermark. An interval that starts before the raw retention period or lacks a time zone SHALL be rejected, and a window without Measurements SHALL leave an existing result unchanged (FR-62, FR-32).

#### Scenario: Backfill repeated
- **WHEN** the same interval is backfilled twice
- **THEN** the number of results is the same after both runs and the watermark is unchanged

#### Scenario: Interval beyond retention
- **WHEN** a backfill starts before the raw retention period
- **THEN** the run fails before writing and names the earliest allowed start

### Requirement: Least-privilege result storage
Analysis results SHALL be stored in dedicated tables created by a reviewed, repeatable migration. The flow's database role SHALL read telemetry and write only those tables, and members of the reader role SHALL be able to read the results (FR-63, ADR-0021).

#### Scenario: Measurements protected
- **WHEN** the workflow login attempts to insert, update or delete a Measurement
- **THEN** the database refuses with a permission error

#### Scenario: Results queryable
- **WHEN** a reader login selects analysis results
- **THEN** it receives them and cannot modify them

### Requirement: Traceable results
Each stored result SHALL record the analysis version, the run that produced it and the UTC time it was computed, separately from the window's source time (FR-63).

#### Scenario: Result to run
- **WHEN** a user reads a result
- **THEN** its run identifier leads to that run's logs in the UI while the run history is retained

### Requirement: External workflow credentials
The workflow login's password SHALL be supplied outside source control, and the runner SHALL stop with a message naming the missing setting when it is absent (FR-63, NFR-10).

#### Scenario: Missing password
- **WHEN** the bundle starts without the workflow password
- **THEN** the runner exits with a message naming the setting, and no other service is affected
