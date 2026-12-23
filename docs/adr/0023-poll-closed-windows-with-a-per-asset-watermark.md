---
status: accepted
---

# Poll closed windows with a per-Asset watermark

Workflows find new telemetry by polling on a schedule. The unit of work is one Asset and one fixed UTC window aligned to the epoch, `start <= time < end` on the source timestamp (ADR-0009, ADR-0020). A window is processed once it ended at least a settle delay ago.

A watermark per analysis, Asset and window length records the end of the last processed window that held Measurements. Per Asset, because Batches are ordered per Asset (ADR-0004) and one Asset can lag another. Windows without Measurements at the end of the stored data do not move it, so an ingestion outage of any length holds the watermark in place instead of skipping the delayed windows.

Every run also recomputes the windows in a lookback before the watermark. The lookback is relative to the watermark, not to the present, so the window an outage cut short is recomputed once the buffered Batches arrive. Anything later than that needs an explicit backfill, which never changes a watermark.

Repeating a window is safe: its results are replaced and the watermark advances in one transaction, under a lock taken before the window is read. A run that waited for the lock therefore cannot overwrite a result with one computed from older data. Correctness does not depend on the orchestrator preventing overlapping runs.

To save work, a scheduled run skips an Asset that another scheduled run is processing. It claims the Asset with a PostgreSQL session lock, which disappears with the connection, so a killed run never blocks the next one.

## Considered Options

- **Recompute the last N windows without state** — simpler, but downtime longer than N windows needs a manual backfill.
- **One watermark for all Assets** — a current Asset would move it past a lagging one.
- **An event from the Transformer after storage** — reacts faster, but there is no atomic trigger between the database write and the offset commit; it needs an outbox in the write path (ADR-0003).
- **Prefect's deployment concurrency limit instead of the Asset claim** — tested with Prefect 3.9.8: after the runner was killed, the run kept its slot and new runs were cancelled for the whole 90 seconds observed. Slot leases are kept in the server's memory while the slot count is persisted, so a server restart can leave the slot taken for good.
- **Filter by ingest time** — finds late Measurements directly, but the Query SDK selects by source timestamp and `ingested_at` is not indexed.

## Consequences

Results lag the plant by up to one window, the settle delay and one schedule interval. Each run repeats a bounded amount of work. A Measurement stored for a window older than the lookback, for example by a future dead-letter replay (issue #11), is missed until someone runs a backfill.
