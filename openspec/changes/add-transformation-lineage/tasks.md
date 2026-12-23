# Tasks

On 2026-12-23 the reviewer accepted the recommendations for the four open decisions of issue #13 and asked for research through implementation in one go, so the task groups are not interrupted by review checkpoints. The development machine has no Docker: a task whose verification needs containers is ticked only after CI has run it.

## 1. Decisions

- [x] 1.1 Record ADR-0029 to ADR-0031, the CONTEXT.md terms (Run, Definition, Evidence, Lineage) and FR-80 to FR-83 in the design document; verify `npx -y @fission-ai/openspec@1.14.3 validate add-transformation-lineage --strict` passes

## 2. What ran

- [x] 2.1 Let the runner report implementation, platform and installed packages, and build the definition from script, context and runtime; verify unit tests cover the reported runtime of the real runner, a stable digest, and a new digest after a change of script, parameter, output or package
- [ ] 2.2 Add `007_transformation_lineage.sql`; verify an integration test applies all migrations twice on an existing database, that the database refuses changed texts, definitions and runs, and that the reader role can read and not write the new tables

## 3. What a run was made of

- [x] 3.1 Record the evidence and calculation time of a run in the engine; verify unit tests cover modified, unchanged, flagged and rejected inputs, an output with two inputs, every stage that decides a Quality, and timestamps finer than a microsecond
- [ ] 3.2 Store definition, run and evidence in the transaction of the Measurements and refuse to start without the migration; verify integration tests cover both examples end to end, a failed transaction, an unusual input, and a database without migration 007 with scripting on and off
- [ ] 3.3 Keep failed runs that a replay replaces; verify an integration test shows two failed runs and a succeeded one in order with their versions and replay ids

## 4. Reading it back

- [ ] 4.1 Add `lineage()` with models, states and errors to `telemetrix-query` 0.2.0; verify unit tests read a run recorded by the Transformer's own tests, and integration tests cover derived and raw Measurements, all five states, a missing Measurement, a missing migration and the reader login
- [ ] 4.2 Add `examples/explain_measurement.py`; verify integration tests cover the explanation of an outlier and of a converted value, a repeated calculation, a different result, and expired input

## 5. Verification

- [ ] 5.1 Prove that lineage survives deployments, crashes and repeats; verify integration tests cover two script versions, a stop before and after the storage commit, a repeated delivery, and two Batches with the same Sample
- [ ] 5.2 Measure what lineage costs a transformed Batch of 500 Samples and record it in `docs/m14-review.md`; verify that Batches without a transformation run the same statements as before
- [ ] 5.3 Add `scripts/Test-M14Lineage.ps1` and the CI job `lineage-review`, which follow the guide against the Transformer image; verify the job passes on the PR

## 6. Documentation and milestone verification

- [ ] 6.1 Write `docs/lineage.md` (what is recorded, how Quality is decided, reading, repeating a calculation, retention, access, workflow results) and update the guides of transformations, dead letters and the SDK, README and ROADMAP; verify the commands and outputs in the guide are those of the tests
- [ ] 6.2 Run the full Release .NET suite with zero warnings and all CI jobs, and record the evidence in `docs/m14-review.md`
- [ ] 6.3 Verify the M14 "Done when" criterion on the running pipeline by hand, following `docs/m14-review.md`
