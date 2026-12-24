# Design

## Context

See [proposal.md](proposal.md) for motivation and the specs for behaviour. Facts that shape the approach:

- `transformation_run` has one row per Batch and label. `measurement.batch_id` and `tag.derived_by` lead from a derived Measurement to it.
- The runner gets the `batch` and `context` arguments as JSON that the Transformer has already built, so the exact input exists as bytes and costs nothing to produce again.
- `measurement` holds neither status codes nor server timestamps. The unit and valid range of a Tag can change after a Measurement was stored.
- `(tag_id, time)` is unique. A Batch that repeats a stored Sample adds nothing, whatever its run calculated.
- A replay replaces a failed run in place, so the earlier version and error are lost from the database.
- `now()` is the start of the transaction, so `processed_at` of a run equals `ingested_at` of its Measurements. Neither says when the script ran.
- The endpoint and the other names of a Batch may hold a NUL character. `text` and `jsonb` refuse it, and the live stream would then repeat that Batch forever. `json` keeps the escape as it is.
- PostgreSQL keeps microseconds. Npgsql cuts the seventh digit of a source timestamp off, while a cast in SQL rounds it.
- A retention policy needs a hypertable, and a hypertable needs its time column in every unique key.
- Members of `telemetrix_reader` can read tables that later migrations add (migration 004).
- Measured on PostgreSQL 17 with Batches of 25 Samples: the evidence of a run takes 2.2 kB after compression, its Measurements 5.5 kB. With 500 Samples it is 23 kB and 107 kB.

## Goals / Non-Goals

**Goals:**
- Answer "where does this value come from" for one Measurement with one call.
- Lineage that cannot disagree with the Measurements, and cannot be changed afterwards without the database noticing.
- No cost for Batches without a transformation.

**Non-Goals:**
- Proof against someone with owner access to the database. The checks catch mistakes, not an attacker who drops them.
- Tracing many Measurements at once, or listing runs. Both can be added when someone needs them.
- Recording files, clocks or random numbers that a script uses against its contract.

## Decisions

### Schema

| Table | One row per | Kept | Written by |
| --- | --- | --- | --- |
| `transformation_script` | script version | no limit | first run that uses it |
| `transformation_definition` | distinct definition | no limit | first run that uses it |
| `transformation_run` (extended) | Batch and label | as before | every run |
| `transformation_run_history` | failed run that was replaced | no limit | the replay that replaces it |
| `transformation_evidence` | succeeded run | 30 days, hypertable | every succeeded run |

New columns of `transformation_run`: `definition_id`, `calculated_at` (clock of the Transformer when the script was called), `run_number` (default 1) and `replay_id` (null for the live stream). All are null or have a default, so an earlier Transformer can still write its rows.

`label` and `script_version` of a definition are generated from its document, so they cannot disagree with it. The trigger that refuses updates covers `transformation_run` and `transformation_run_history`. It raises SQLSTATE 23514, which the replay path treats as permanent.

### Definition document

```json
{
  "entryPoint": "transform",
  "context": { "contractVersion": 1, "label": "…", "version": "sha256:…", "parameters": { }, "outputs": { } },
  "runtime": { "python": "3.12.3", "implementation": "CPython", "platform": "linux-x86_64-glibc2.39",
               "packages": { "numpy": "2.1.3" }, "runner": "sha256:…" }
}
```

`context` is the second argument of the script, byte for byte. The runner reports `python`, `implementation`, `platform` and `packages` in its ready line; the Transformer adds the digest of the runner file. `platform` leaves the kernel out, because it changes without a deployment and does not affect a calculation. Packages are all distributions the isolated interpreter can import, whether or not a script uses them.

### Evidence documents

`input` is the first argument of the script, byte for byte. `output` is built by the Transformer:

```json
{
  "samples": [ { "tag": "FlowRateClean", "time": "2026-12-23T08:00:02Z", "value": 52, "quality": "uncertain",
                 "qualityFrom": "flagged-input", "inputs": [2] } ],
  "tags": { "FlowRate": { "tagId": 2, "unit": "m3/h", "minValid": 0, "maxValid": 80 }, "FlowRateClean": { } }
}
```

- `time` is the time as `measurement` holds it, cut to microseconds.
- `inputs` are positions in `input.samples`.
- `tags` holds every Tag of the input and output with its id, unit and range at that moment.
- `qualityFrom` is the last stage that lowered the Quality: `inputs`, `flagged-input`, `script` or `range`. It is `inputs` when no later stage did.

Flagged and rejected Samples stay in `sample_disposition`. Modified and unchanged ones follow from `inputs`.

### Writing

In the storage transaction, for a Batch with a new run:

1. For a replay: move a failed run of the same Batch and label to the history.
2. If this process has not stored the definition yet: insert script and definition, `ON CONFLICT DO NOTHING`.
3. Insert the run, `ON CONFLICT DO NOTHING`. If it exists, nothing derived is written, as before.
4. Measurements and dispositions, as before.
5. Insert the evidence of a succeeded run.

The writer remembers which definitions it has committed, so step 2 happens once per definition and process. It forgets them when a write fails; otherwise a definition that was deleted by hand would make every retry fail.

The engine builds the definition once per script and worker. A restarted worker reports its runtime again and gets a definition of its own if something changed.

### Reading

`lineage(tag_id, time)` runs one statement that joins the Measurement, its Tag and Asset, the run, its history, definition, script, dispositions and evidence. For a raw Measurement it takes the run of the Batch, whatever its label. The SDK picks the output and its inputs from the documents by Tag id and time.

| State | When |
| --- | --- |
| `recorded` | the evidence is there and holds the Sample |
| `expired` | the run succeeded and has a definition, but its evidence is gone |
| `failed` | the run failed |
| `not-recorded` | the run was stored before migration 007, or its row was deleted |
| `not-transformed` | the Batch has no run, or the Sample was not part of the input, for example because a replay stored it later |

For a source Sample the SDK also says what its Quality came from: `status-code`, `no-value` or `range`. This follows from the status code, the value and the range in the evidence.

### Reproduction

`examples/explain_measurement.py` prints the lineage of one Measurement. With `--reproduce` it compiles the stored text, calls the entry point with the stored `input` and `context`, applies the Quality rule of contract version 1 and compares value and Quality. It reports a different Python, platform or package, and it stops with a reason when evidence, script or contract version do not allow a calculation.

## Risks / Trade-offs

- [Evidence takes 40 % of the space of the Measurements of a transformed Asset] → documented with numbers; the evidence of other Assets is zero, and the policy can be shortened.
- [A secret in a script or parameter becomes readable] → the migration and both guides say so before anything is stored; the script contract has no use for one.
- [The database refuses something in a document, and the live stream stops at that Batch] → `json` takes every document that the runner accepted; tests cover NUL characters, numbers beyond `jsonb` and the longest Batch.
- [Another process stores the same definition at the same moment] → both insert in the same order, and the second waits and does nothing.
- [The two retention jobs run at different times] → the state `expired` exists for this.
- [Listing the installed packages delays the start of the worker] → about 0.1 s, once per start, before Batches are consumed or after a worker was killed.

## Migration Plan

1. Review and apply `007_transformation_lineage.sql`. A running Transformer of the previous version is not affected.
2. Deploy the new Transformer. With scripting enabled it refuses to start without the migration and names it.
3. Install `telemetrix-query` 0.2 where lineage is read. Version 0.1 keeps working.
4. Roll back by deploying the previous Transformer; the schema can stay. Its runs have no definition or evidence and are reported as `not-recorded`. It cannot replace failed runs, because updates are refused.

## Test Strategy

- Unit tests: definition and its digest, evidence of every disposition, stage that decided the Quality, runtime reported by the real runner, SDK parsing and states. One file with a recorded run is written by the Transformer's tests and read by the SDK's, so the two cannot drift apart.
- Container tests: migration on an existing database, twice; end to end with two script versions; crash before and after the commit; repeated Samples; replays that fail and succeed; retention; reader role.
- `scripts/Test-M14Lineage.ps1` in CI: the documented commands against the Transformer image, with the SDK installed as a consumer would.
- This machine has no Docker. The same code is exercised first against PostgreSQL 17 compiled to WebAssembly, outside the repository; tasks that need containers are ticked only after CI has run them.
