# Proposal

## Why

The Transformer sets aside what it cannot process on `plant.telemetry.dlq`, but nothing brings it back ([issue #11](https://github.com/quenzvezda/Telemetrix/issues/11)). After someone adds a missing Tag or fixes a script, the rejected telemetry can only be recovered by copying Kafka payloads by hand, without a trace of who replayed what and whether it was stored.

Milestone: M13 — Dead-letter inspection and replay (post-M12 backlog). On 2026-12-23 the reviewer asked the agent to work on this issue on its own, from research to implementation. The open decisions of the issue follow the agent's recommendation and are recorded for review in ADR-0025 to ADR-0028.

## What Changes

- FR-70: an operator command of the Transformer, `dead-letters`, lists dead letters by rejection time, Asset, Batch id and reason, and shows one with its original payload, key, headers and Kafka location. It joins no consumer group and commits nothing.
- FR-71: the command replays selected dead letters unchanged through a new topic, `plant.telemetry.replay`, which the Transformer owns and consumes apart from the live stream and at a limited rate. A replay that is rejected again is not dead-lettered again, and nothing is replayed by itself.
- FR-72: migration `006_dead_letter_replay.sql` records every attempt. Publication and processing outcome are separate facts, and the outcome is committed together with the Measurements.
- FR-73: failed Python transformations are dead-lettered too, and a replay may finish them after the script is fixed.
- FR-21, FR-23: dead letters say what they cover (`batch`, `samples` or `transformation`) and always carry their source location. The payload and existing headers stay as they are.
- NFR-01, NFR-03, NFR-05: replay keeps Batch and Sample identity, survives a crash without duplicates, and leaves the order of the live stream alone.
- NFR-10, NFR-12, NFR-13: no new credentials, correlated logs, unit and container tests, and a check of the documented commands in CI.

## Capabilities

### New Capabilities
- `dead-letter-replay`: inspecting dead letters, replaying them on request, and tracing each attempt from publication to outcome.

### Modified Capabilities
- `telemetry-transform`: dead letters carry scope and source location, the commit also waits for dead-lettered transformation failures, and per-Asset order is stated for the live stream.
- `python-transformations`: failed runs are dead-lettered, and an operator's replay may replace a failed run.

## Impact

- `src/Telemetrix.Transformer`: new module `DeadLetters` and a command mode in `Program.cs`; small changes in `Consuming`, `Pipeline`, `Scripting` and `Storage`. The Bridge and the message contracts do not change.
- Kafka: topic `plant.telemetry.replay` and group `transformer-replay`, created only when replay is enabled. New headers on dead letters.
- Database: migration `006_dead_letter_replay.sql`, applied explicitly and needed only for replay.
- Configuration: `Replay:Enabled` (default `false`) and `Replay:MaxBatchesPerSecond`; `DEAD_LETTER_REPLAY_ENABLED` in `deploy/.env.example`.
- CI: job `replay-review` runs the documented commands against the Transformer image.
- Docs: ADR-0025 to ADR-0028, CONTEXT.md terms, FR-70 to FR-73, operator guide `docs/dead-letters.md`, review package.

## Out of scope

- A web page: issue #10 can reuse the inspection and replay code.
- Editing payloads (ADR-0026).
- Script lineage and provenance beyond the run record (issue #13).
