---
status: accepted
---

# Keep the evidence of a run with its Measurements

ADR-0018 left lineage at the level of the Batch: a derived Measurement and its raw inputs share a Batch id. That does not say which Samples an output was made from, and `measurement` has neither the raw status codes nor the valid ranges of that moment.

Each succeeded run therefore stores one row in `transformation_evidence`, in the transaction that stores its Measurements:

- `input` is the `batch` argument exactly as the script received it.
- `output` lists every derived Sample with the inputs it was made from, its value and Quality, and which stage decided that Quality.

Both are written with the Measurements or not at all, so they cannot disagree after a crash. The table is a hypertable with the same 30 days as `measurement`, by the latest source timestamp of the input. The reviewer chose the complete input and this retention on 2026-12-23.

**Identity.** Lineage starts at the stored Measurement: its Batch id and the label of its Tag name the run. When two Batches hold the same Tag and source timestamp, the first one stores the Measurement (ADR-0003), and the run of the second never becomes its lineage. The evidence holds the value the script saw, even if the raw Measurement of that instant came from the other Batch.

**Runs are not changed.** A trigger refuses every update of a run. When a replay finishes a failed run (ADR-0028), the failed one moves to `transformation_run_history`, and the new run gets the next number and the id of the replay. An execution whose transaction did not commit leaves nothing behind; the Batch is delivered and calculated again.

A run records when it was calculated, next to when it was stored. The two differ when the database was down in between.

## Considered Options

- **One row per output** — natural to join, but on top of every derived Measurement it writes another row and an index entry, and still lacks the input.
- **Links to raw Measurements only** — about a third less space, but without status codes, and wrong when another Batch stored that Measurement or the range of a Tag has changed.
- **Read the Batch from Kafka again** — nothing to store, but the raw topic keeps seven days and has no index by Batch id.
- **New columns on `measurement`** — touches every Batch, also those without a script.

## Consequences

At default settings the evidence of a transformed Asset with five Tags takes about 38 MB a day, 40 % of what its Measurements take, and storing a transformed Batch takes one more insert. Batches without a transformation are written exactly as before.

Evidence is dropped by its own daily job, up to a day before or after the Measurements of the same time; readers must expect that. Runs, their history and flagged or rejected Samples have no retention policy, as before. A failed run stores no evidence, because its dead letter holds the input.

A Transformer from before this decision keeps working on the new schema, but it cannot replace a failed run: its update is refused and the replay is recorded as rejected.
