---
status: accepted
---

# Read lineage through the Query SDK

`telemetrix-query` 0.2 adds `lineage(tag_id, time)`. It returns one Measurement with its Batch id, source Samples, run and definition, read with one statement and therefore from one moment. It works for raw Measurements too, and then shows what the script decided about the Sample and what was made from it.

What is missing is named, not left out: the evidence has expired, the run failed, it was stored before lineage was recorded, or the Sample was never transformed. A database without migration 007 raises an error that names the file.

Repeating a calculation is an example, `explain_measurement.py --reproduce`, and not a method of the SDK. It runs program text that comes from a database, and that should be a visible decision of the person who does it. The example compares the result with what is stored and reports differences between the recorded and the local Python. It promises nothing beyond that: a script that breaks its contract and reads a clock or a file gives another result.

**Workflow results stay apart** (issue #9, ADR-0024). They are computed after storage from many Batches, replaced whenever a window is repeated, and already name their analysis version, window and flow run. Putting them into the tables of ADR-0029 and ADR-0030 would mix results that are final with results that are replaced. The reviewer confirmed this on 2026-12-23.

## Considered Options

- **A `lineage` command of the Transformer, like `dead-letters`** — reuses its code to repeat a calculation exactly, but only operators can reach it, and those who ask where a value comes from are analysts.
- **A SQL view** — convenient in Grafana, but makes the JSON documents a public interface. The guide shows the SQL for those who need it.
- **A page** — belongs to the web view of issue #10, which can read the same tables.

## Consequences

The SDK reads the documents of ADR-0029 and ADR-0030, so a change to their form needs an SDK release in the same change (ADR-0019). The example repeats the rule for derived Quality in Python and accepts only the contract version it knows.
