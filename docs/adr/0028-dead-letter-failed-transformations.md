---
status: accepted
---

# Dead-letter failed transformations and let a replay finish them

ADR-0018 records a failed transformation in `transformation_run`, stores the raw Measurements and leaves re-processing to controlled replay (issue #11). Without the Batch there is nothing to replay: the raw topic keeps it for seven days and cannot be searched by Batch, and `measurement` holds neither status codes nor server timestamps.

The Samples a failed script saw are therefore also published to `plant.telemetry.dlq` with reason `transformation-failed`, after the database write and before the offset is committed. If the Transformer stops in between, the redelivered Batch finds its failed run and publishes the dead letter again, at least once like unknown Tags.

A replay may replace a failed run, which stored no output, so no result is overwritten and no versions are mixed. A succeeded run stays final (ADR-0017). Redelivery, a script change or a restart alone still never transform a Batch again; only an operator's replay does.

Samples that were rejected for an unknown Tag are stored as raw Measurements when they are replayed, but are never transformed on their own, because a script expects the whole Batch.

## Considered Options

- **Keep failures in the database only and re-read the raw topic** — works for seven days instead of thirty, needs the source position of every run and gives operators a second list to watch.
- **Rebuild the script's input from `measurement`** — a script would see different input than the first time.
- **Leave failed runs as they are** — a fixed script helps only future Batches; the derived Measurements of the past stay missing.

## Consequences

A script that fails for every Batch copies every labeled Batch of that Asset to the dead-letter topic until it is fixed, for 30 days each. After the run row is replaced, the earlier failure stays visible in the dead letter, for as long as Kafka keeps it.

Extended by ADR-0030: the replaced run is also kept in the database.
