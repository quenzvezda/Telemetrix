# Spec Delta

## MODIFIED Requirements

### Requirement: Tag resolution with unknown-tag policy
The transformer SHALL resolve each sample's asset and tag names to the database tag id. For names not in the database it SHALL apply the configured policy: `dead-letter` (default) sends those samples, as a batch with the original key and batch id, an `unknown-tag` reason, the source location and the number of samples in the original batch, to `plant.telemetry.dlq` and stores the rest; `create` is an explicit opt-in that inserts the tag without unit or range and stores the sample (FR-23, ADR-0011).

#### Scenario: Unknown tag, default policy
- **WHEN** a Pump01 batch contains samples for `FlowRate` and for an unknown tag `Torque`
- **THEN** the `FlowRate` samples are stored and the `Torque` samples appear on `plant.telemetry.dlq` with the original batch id, reason `unknown-tag`, scope `samples` and the partition and offset of the original batch

#### Scenario: Unknown tag, create policy
- **WHEN** the policy is `create` and a batch contains the unknown tag `Torque`
- **THEN** a `tag` row for (`Pump01`, `Torque`) exists afterwards and its samples are stored

### Requirement: Commit only after a durable write

The transformer MUST commit a batch's offset only after all known-tag samples have been durably written to the database, together with the batch's transformation run record, derived measurements and dispositions when a transformation applies, and all rejected samples and failed transformations have been acknowledged by the dead-letter topic, or the entire invalid batch has been acknowledged by the dead-letter topic (ADR-0011, ADR-0018, ADR-0028). A failed write MUST NOT be committed and SHALL be retried (FR-24).

#### Scenario: Write succeeds
- **WHEN** a batch's measurements are written successfully
- **THEN** the transformer SHALL commit the offset following that batch

#### Scenario: Database unavailable
- **WHEN** the database write for a batch fails
- **THEN** the transformer SHALL NOT commit the offset
- **AND** SHALL retry the same batch until the write succeeds or the transformer stops

#### Scenario: Transformer killed mid-batch
- **WHEN** the transformer process is killed after writing a batch but before committing it, and is restarted
- **THEN** the batch SHALL be consumed again
- **AND** the `measurement` table SHALL contain no duplicate and no missing rows for that batch (NFR-03)

#### Scenario: Transformation recorded atomically
- **WHEN** a labeled batch is transformed and its write transaction fails
- **THEN** neither its raw measurements nor its derived measurements nor its run record are stored, and the offset is not committed

#### Scenario: Stopped before a failure is dead-lettered
- **WHEN** the transformer stops after storing a failed run and before the dead-letter topic has acknowledged it, and is restarted
- **THEN** the batch SHALL be consumed again and its failure SHALL be dead-lettered

### Requirement: Dead-letter invalid batches

The transformer SHALL publish any batch that fails schema validation (unparseable JSON, missing required fields, an asset id or tag that the database cannot store, unsupported `schemaVersion`, a `transformation` field on a version 1 batch, or an invalid transformation label) to `plant.telemetry.dlq` with the original key and payload, and an error-reason header, then continue with the next batch (FR-21). Schema versions 1 and 2 are supported (ADR-0017).

#### Scenario: Malformed payload
- **WHEN** a message on `plant.telemetry.raw` is not valid JSON
- **THEN** the transformer SHALL publish it unchanged to `plant.telemetry.dlq` with the original key
- **AND** the message SHALL carry a header describing the validation error
- **AND** the transformer SHALL commit past it and process the next message

#### Scenario: Unsupported schema version
- **WHEN** a batch declares a `schemaVersion` the transformer does not support
- **THEN** the batch SHALL be dead-lettered with a reason naming the unsupported version
- **AND** no measurement from it SHALL be written

#### Scenario: Invalid transformation label
- **WHEN** a version 2 batch carries the transformation `../evil.py`
- **THEN** the batch SHALL be dead-lettered with reason `schema-violation`
- **AND** no measurement from it SHALL be written

#### Scenario: Name with a NUL character
- **WHEN** a sample names a tag that contains the character U+0000
- **THEN** the batch SHALL be dead-lettered with reason `schema-violation`, and the next batch SHALL be processed

### Requirement: Per-asset ordering

The transformer SHALL process the batches of one asset on `plant.telemetry.raw` in the order they were produced, and so its samples in source-timestamp order (NFR-05). Replayed batches SHALL be processed apart from that stream, in the order of their publication; their samples are late by definition and SHALL be stored under their source timestamps (ADR-0026).

#### Scenario: Consecutive batches of one asset
- **WHEN** two batches for the same asset are produced one after the other
- **THEN** the transformer SHALL write the earlier batch before the later one
- **AND** within the stored data, source timestamps per tag SHALL be monotonically non-decreasing in processing order

#### Scenario: Replay between live batches
- **WHEN** an old batch is replayed while live batches of the same asset arrive
- **THEN** the live batches SHALL still be written in the order they were produced
