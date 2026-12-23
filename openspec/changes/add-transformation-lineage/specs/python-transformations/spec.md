# Spec Delta

## ADDED Requirements

### Requirement: Text from scripts can always be stored
The transformer SHALL store a run whatever text its script raises or returns. In an error, a NUL character or text that is not valid Unicode SHALL be replaced; in a result, it SHALL make the output `malformed-output` (FR-27, FR-28, NFR-01).

#### Scenario: Error quotes a NUL character
- **WHEN** a script raises an error that holds a NUL character and a lone surrogate
- **THEN** the run is recorded with reason `script-error` and a readable error, the raw Measurements are stored, and the next Batch is processed

#### Scenario: Reason that cannot be stored
- **WHEN** a script flags a Sample with a reason that holds a NUL character
- **THEN** the run is recorded as failed with reason `malformed-output`

## MODIFIED Requirements

### Requirement: Atomic transformation record
The raw Measurements, derived Measurements, dispositions, the definition when it is new, one `transformation_run` row per Batch and label and the evidence of a succeeded run SHALL be written in one transaction before the offset is committed (FR-24, FR-28, FR-80, FR-81, NFR-03).

#### Scenario: Successful run
- **WHEN** a labeled Batch is transformed successfully
- **THEN** its run row has status `succeeded`, the script version, the definition and input, disposition and output counts, its evidence is stored, and the offset is committed after the transaction
