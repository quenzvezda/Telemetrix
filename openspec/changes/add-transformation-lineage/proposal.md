# Proposal

## Why

A derived Measurement names its Batch and its transformation label, and the run names the SHA-256 of the script. That is where the trail ends ([issue #13](https://github.com/quenzvezda/Telemetrix/issues/13)). The text behind the digest is lost as soon as the file changes, the parameters and the Python version are not recorded at all, nothing says which Samples an output was made from, and a replay overwrites the failed run it finishes. So nobody can explain why a value or Quality changed, or repeat the calculation.

Milestone: M14 — Transformation lineage (post-M13 backlog). On 2026-12-23 the reviewer accepted four recommendations: keep script text without a time limit, keep the complete input of a run for 30 days, keep failed runs that a replay replaced, and leave the results of post-storage workflows out of this model.

## What Changes

- FR-80: migration `007_transformation_lineage.sql` stores the text of every script version and one definition per distinct combination of script, parameters, declared outputs, contract version and Python runtime. Both are identified by the digest of their content and shared by all runs that used them.
- FR-81: every succeeded run stores the exact input the script received and, for each output, the input Samples it was made from and what decided its Quality. This happens in the transaction that stores the Measurements, and it expires with them.
- FR-82: a recorded run is never changed. A replay that finishes a failed run moves the failed one to a history, and the new run names the replay that produced it.
- FR-83: the Query SDK traces a Measurement to its Batch, source Samples, run and definition, and says explicitly what has expired or was never recorded. An example explains a Measurement and repeats its calculation.
- NFR-01, NFR-03: Measurements and lineage commit or fail together, also after a crash or a repeated delivery.
- NFR-06, NFR-07: Batches without a transformation take exactly the path they take today. Lineage adds one insert to a transformed Batch.
- NFR-10, NFR-13: scripts and parameters must not hold secrets, which the documentation says; unit tests, container tests and a check of the documented commands in CI.

## Capabilities

### New Capabilities
- `transformation-lineage`: recording what a transformation run was made of, keeping it consistent with the Measurements, and reading it back.

### Modified Capabilities
- `python-transformations`: the atomic record of a run also covers its definition and evidence.

## Impact

- `src/Telemetrix.Transformer`: `Scripting` (definition, evidence, runtime reported by the runner) and `Storage/MeasurementWriter.cs`. Bridge, message contracts and Kafka topics do not change, and neither does the script contract.
- Database: migration `007_transformation_lineage.sql`, applied explicitly. From this version on the Transformer needs it when scripting is enabled; with scripting disabled, the default, nothing changes.
- SDK: `telemetrix-query` 0.2.0 with `lineage()`; `deploy/workflows` accepts that version.
- CI: job `lineage-review` runs the documented commands against the Transformer image.
- Docs: ADR-0029 to ADR-0031, CONTEXT.md terms, FR-80 to FR-83, guide `docs/lineage.md`, review package.

## Out of scope

- A page in a web view: issue #10 can read the same tables.
- Lineage of workflow results in `tag_window_analysis` (ADR-0031).
- Raw status codes of Batches that no script transformed.
- Transforming history again with a new script version.
