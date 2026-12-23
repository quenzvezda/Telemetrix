# Spec Delta

## MODIFIED Requirements

### Requirement: Atomic transformation record
The raw Measurements, derived Measurements, dispositions, the definition when it is new, one `transformation_run` row per Batch and label and the evidence of a succeeded run SHALL be written in one transaction before the offset is committed (FR-24, FR-28, FR-80, FR-81, NFR-03).

#### Scenario: Successful run
- **WHEN** a labeled Batch is transformed successfully
- **THEN** its run row has status `succeeded`, the script version, the definition and input, disposition and output counts, its evidence is stored, and the offset is committed after the transaction
