---
status: accepted
---

# Replay through a topic the Transformer owns

A replay publishes a dead letter's original key and payload bytes, unchanged, to `plant.telemetry.replay`, together with its original headers and a replay id. The Transformer creates the topic (one partition, seven days) and consumes it in a group of its own, `transformer-replay`, one Batch at a time and at most `Replay:MaxBatchesPerSecond` (default 10). Replay is off until `Replay:Enabled` is set.

**Order.** `plant.telemetry.raw` stays what the Bridge produced, in the order the Bridge produced it, so NFR-05 keeps holding for the live stream. Replayed Samples are late by definition. They keep their Batch id, key and source timestamp, are replayed in the order in which they were rejected, and are stored beside newer Measurements. That is safe because the Transformer carries no state from one Batch to the next (ADR-0018) and `(tag_id, time)` makes storage independent of order (ADR-0003).

**Loops.** A replay that is rejected again is not dead-lettered again. Its attempt records why, and the original dead letter, which stays in its topic, remains the one thing to replay. Nothing is ever replayed without a request.

**Isolation.** The replay consumer runs in the Transformer's process but fails on its own: it restarts after an error and never stops live processing. It has its own Tag cache and, with scripting enabled, its own Python worker, so a live Batch never waits behind the lookup or the script of a replay.

## Considered Options

- **Back to `plant.telemetry.raw`** — reuses the live path, but the topic belongs to the Bridge (ADR-0007), replays would sit between live Batches of the same Asset, and a large replay would delay live data.
- **Process inside the command, without Kafka** — an immediate result, but the command would need the Python runtime, would bypass the rate limit when run twice, and would lose the remaining work when its terminal closes.
- **A queue table in PostgreSQL** — saves a topic, but passes Batches around the backbone (ADR-0001) and still has to read each payload from Kafka.
- **A new dead letter for every failed replay** — restarts the 30-day retention, but multiplies copies of the same Samples and needs a limit to stop loops.
- **Repairing payloads** — a payload that is not a valid Batch has no identity to preserve, and a hand-written one would be stored as if the plant had sent it. Fix the producer instead.

## Consequences

What was computed from Measurements before a replay does not include the late ones: rollups older than the refresh policy's one hour need a manual refresh, and workflow windows older than the lookback need a backfill (ADR-0023). The command and the operator guide say so. A refresh must not reach behind the 30-day retention of raw Measurements, because it would recompute, and so erase, rollups whose raw Measurements are gone; the command limits the range it prints. A second Python worker costs memory once the first labeled Batch is replayed. A replay that waits longer than seven days for the Transformer is lost from its topic and can be requested again while the dead letter is retained.
