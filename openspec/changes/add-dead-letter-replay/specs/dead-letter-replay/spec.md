# Spec Delta

## Purpose

Lets an operator see what the transformer set aside, replay it deliberately after the cause is fixed, and tell a published replay from a stored one.

## ADDED Requirements

### Requirement: List dead letters
The transformer SHALL provide an operator command that lists dead letters, newest first, and filters them by rejection time, Asset, Batch id, reason and whether a replay has already stored them. A page SHALL be bounded in results and in dead letters read, and SHALL say how to continue when either bound is reached (FR-70).

#### Scenario: Filtered list
- **WHEN** an operator lists the dead letters of `Pump01` with reason `unknown-tag` from a given time on
- **THEN** only those are listed, each with its offset, rejection time, reason, scope, Asset, Batch id, number of Samples and latest replay

#### Scenario: More dead letters than one page
- **WHEN** more dead letters match than the limit allows, or the read bound is reached first
- **THEN** the output names the option that continues where the page stopped

#### Scenario: Time without an offset
- **WHEN** a time filter is given without `Z` or a UTC offset
- **THEN** the command refuses it and explains the expected format

### Requirement: Show the original payload and context
The command SHALL show a dead letter's original key, payload and headers, its location on `plant.telemetry.dlq`, and its source topic, partition and offset when they are recorded. A payload that is not a valid Batch, or not text, SHALL be shown as well. Control characters from a payload, key or header SHALL be escaped before they reach a terminal (FR-70).

#### Scenario: Malformed payload
- **WHEN** an operator shows the dead letter of the payload `{broken`
- **THEN** the output holds that text, the original key, reason `invalid-json`, the validation error and the source offset

#### Scenario: Expired dead letter
- **WHEN** an operator shows an offset that Kafka no longer retains
- **THEN** the command says so and names the oldest offset it can show

### Requirement: Scope of a rejection
Every dead letter SHALL be presented with its scope: `batch` when nothing of the Batch was stored, `samples` when only these Samples were rejected, and `transformation` when the Samples were stored and only the transformation output is missing (FR-21, FR-23, FR-70, FR-73).

#### Scenario: Partly stored Batch
- **WHEN** one of the seven Samples of a Batch names an unknown Tag
- **THEN** its dead letter is presented with scope `samples` and as 1 of 7 Samples

#### Scenario: Dead letter from an earlier version
- **WHEN** a dead letter without a scope header is shown
- **THEN** its scope follows from its reason, and a total that was not recorded is shown as unknown

### Requirement: Inspection changes nothing
Listing, showing and requesting a replay SHALL NOT join a consumer group, change a committed offset, or change or delete a dead letter (FR-70).

#### Scenario: Offsets stay in place
- **WHEN** an operator lists, shows and replays dead letters while the transformer runs
- **THEN** the committed offsets of group `transformer` are those of the live stream, no consumer group exists for the command, and the dead letters are unchanged

### Requirement: Replay on request, unchanged
An operator SHALL be able to replay dead letters by offset, or all that match a filter after an explicit confirmation. A replay SHALL publish the original key and payload bytes with the original headers and a replay id to `plant.telemetry.replay`. The command SHALL refuse a dead letter whose payload is still not a valid Batch, and SHALL NOT offer to edit payloads (FR-71).

#### Scenario: Missing Tag added
- **WHEN** a Batch with a known and an unknown Tag was partly stored, the missing Tag is added and its dead letter is replayed
- **THEN** the rejected Samples are stored under their original Batch id and source timestamps, and the Samples stored before are not duplicated

#### Scenario: Still not a valid Batch
- **WHEN** an operator replays a dead letter with reason `invalid-json`
- **THEN** nothing is published, no attempt is recorded and the validation error is shown

#### Scenario: Samples beyond the raw retention
- **WHEN** an operator replays a dead letter with Samples older than the 30 days for which raw Measurements are kept
- **THEN** the command refuses it unless it is forced, because those Measurements would be dropped again

#### Scenario: Filter without confirmation
- **WHEN** an operator asks to replay everything that matches a filter without confirming it
- **THEN** the command shows what it would replay and publishes nothing

### Requirement: Separate and limited replay path
The transformer SHALL consume `plant.telemetry.replay` in consumer group `transformer-replay`, one Batch at a time in the order of publication and no faster than a configured rate. Replay SHALL be disabled by default. A failure while replaying SHALL NOT stop or delay the consumption of `plant.telemetry.raw` (FR-71, NFR-05).

#### Scenario: Late Samples
- **WHEN** rejected Samples are replayed after newer Samples of the same Asset were stored
- **THEN** they are stored under their source timestamps, and the newer Measurements are unchanged

#### Scenario: Slow script in a replay
- **WHEN** the script of a replayed Batch runs until its timeout while labeled live Batches arrive
- **THEN** the live Batches are transformed and stored without waiting for it

#### Scenario: Replay path fails
- **WHEN** the replay consumer fails with an unexpected error
- **THEN** the error is logged, live Batches are still processed, and the replay is processed once the consumer has recovered

### Requirement: No replay loops
A replay that is rejected again SHALL NOT be written to `plant.telemetry.dlq`. Its attempt SHALL record the reason, and the original dead letter SHALL stay available for another replay. The system SHALL NOT replay anything without a request (FR-71).

#### Scenario: Rejected again
- **WHEN** a dead letter is replayed while its Tag is still missing
- **THEN** the attempt has outcome `rejected` naming the Tag, and the number of dead letters is unchanged

### Requirement: Recorded attempts
Every replay SHALL be recorded before it is published, with its dead letter, attempt number, operator, note, time and destination. The publication (`pending`, `acknowledged`, `failed`, or `unknown` when Kafka did not answer) and the processing outcome (`stored`, `partly-stored`, `rejected`, or not confirmed yet) SHALL be recorded and shown separately (FR-72).

#### Scenario: Publication fails
- **WHEN** Kafka does not accept the replay
- **THEN** the attempt is shown with publication `failed` and the error, and the dead letter can be replayed again

#### Scenario: Acknowledgement lost
- **WHEN** Kafka does not answer in time and may have written the replay
- **THEN** the attempt is shown with publication `unknown`, the dead letter can be replayed again, and an outcome that arrives later is still recorded

#### Scenario: Published but not processed
- **WHEN** Kafka has accepted a replay and the transformer has not processed it
- **THEN** the attempt is shown as acknowledged and not confirmed, and not as stored

#### Scenario: History of a dead letter
- **WHEN** a dead letter was rejected again once and stored on the second replay
- **THEN** its history shows both attempts in order, each with its own outcome

### Requirement: Outcome committed with the Measurements
The outcome of a replay and its counts of stored, already stored and rejected Samples SHALL be written in the transaction that stores its Measurements. A replay that is delivered again after its outcome was recorded SHALL store nothing and SHALL NOT change that outcome (FR-72, NFR-01, NFR-03).

#### Scenario: Crash before the offset commit
- **WHEN** the transformer stops after storing a replay and before committing its offset, and is restarted
- **THEN** no Measurement is duplicated and the attempt keeps its first outcome and counts

#### Scenario: Cause fixed between two deliveries
- **WHEN** a replay was rejected for a missing Tag, the Tag is added, and Kafka delivers the same replay again
- **THEN** nothing is stored, the attempt stays `rejected`, and a new replay stores the Samples

### Requirement: Repeated requests
The command SHALL refuse to replay a dead letter while an earlier attempt is in progress or after an attempt has stored it, unless the operator forces it. A forced replay SHALL NOT duplicate Measurements (FR-71, FR-72, NFR-01).

#### Scenario: Command repeated
- **WHEN** the same replay is requested again after it was stored
- **THEN** the command refuses it, naming the earlier attempt, and records no new attempt

#### Scenario: Later attempt fails
- **WHEN** an attempt has stored a dead letter and a later, forced attempt is not published
- **THEN** the dead letter still counts as stored, is not listed as open, and is not selected by a filter

#### Scenario: Forced repeat
- **WHEN** an operator forces a replay that was already stored
- **THEN** a new attempt reports its Samples as already stored and the number of Measurements is unchanged

### Requirement: Late data beyond the replay
After storing Samples that are older than the rollup refresh policy covers, the command SHALL print the statement that adds them to the rollups. The printed range SHALL NOT reach behind the retention of raw Measurements (FR-31, FR-32, FR-71).

#### Scenario: Old Samples replayed
- **WHEN** a replay stores Samples that are three hours old
- **THEN** the output holds a refresh statement for their time range, and running it adds them to the one-minute rollups

#### Scenario: Samples older than the raw retention
- **WHEN** a replay stores Samples that are older than 30 days
- **THEN** no refresh is suggested for that time, and the output warns against one

### Requirement: Replay observability
The transformer SHALL count processed replays by outcome, and SHALL log each with the replay id, Batch id, Asset and outcome (FR-41, NFR-12).

#### Scenario: Metric after two replays
- **WHEN** one replay is stored and one is rejected
- **THEN** `telemetrix.replays.processed` shows one of each outcome
