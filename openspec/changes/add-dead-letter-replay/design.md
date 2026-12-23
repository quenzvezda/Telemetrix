# Design

## Context

See [proposal.md](proposal.md) for motivation and the specs for behaviour. Facts that shape the approach:

- `plant.telemetry.dlq` has one partition and 30 days of retention and is owned by the Transformer. It holds two kinds of dead letters: whole invalid Batches with six `dlq.*` headers, and the Samples of unknown Tags, re-serialised as a Batch, with `dlq.reason` only.
- Nothing in the Transformer keeps state across Batches, and `measurement` is unique by `(tag_id, time)`. Late Samples are therefore safe to store in any order.
- A name with a NUL character passed validation and then failed in PostgreSQL on every delivery, which stopped the Transformer again and again. Found while reviewing this change; such Batches are now dead-lettered as `schema-violation`.
- `TagResolver` never caches a missing Tag, so a Tag added to the database is found without a restart. Scripts are pinned at startup, so a fixed script needs one.
- A failed transformation leaves only a row in `transformation_run`. ADR-0018 deferred its re-processing to this issue.
- An exception that leaves a hosted service stops the Transformer's host, and with it live ingestion.
- The rollup policy of migration 001 refreshes only the last hour, and raw Measurements are dropped after 30 days while rollups are kept for a year. Refreshing a range recomputes the rollups of every Tag in it, so a refresh where raw Measurements are gone erases them.
- Read in the Confluent.Kafka 2.16 source and reproduced on 2026-12-23: `ProduceAsync` reports every failure as not persisted, also when the broker wrote the message. `Produce` with a delivery handler reports the difference.
- Dead letters carry the clock of the Transformer instance that wrote them, so their times do not strictly rise with their offsets.
- The services have no HTTP authentication, and Kafka runs without ACLs in the development stack.

## Goals / Non-Goals

**Goals:**
- One place that answers: what was rejected, why, is it still open, and what did a replay do.
- A replay path that cannot disturb live ingestion, whatever is replayed.
- An outcome that can be trusted because it is committed with the data it describes.

**Non-Goals:**
- A web page, a login, or roles beyond the infrastructure credentials (ADR-0025).
- Automatic replay, scheduled replay and payload editing (ADR-0026).
- Exactly-once publication: a replay may be delivered twice and is stored once.

## Decisions

### Headers on dead letters
Existing headers and payloads do not change. New ones:

| Header | On | Value |
| --- | --- | --- |
| `dlq.scope` | all | `batch`, `samples` or `transformation` |
| `dlq.batch.samples` | `samples`, `transformation` | number of Samples in the original Batch |
| `dlq.error`, `dlq.source.*`, `dlq.timestamp` | now all | as before on invalid Batches; `dlq.error` names the unknown Tags or the failure |
| `dlq.script.version` | `transformation` | version of the script that failed, when the label was registered |

For dead letters written before this change the scope follows from the reason: `unknown-tag` means `samples`, anything else `batch`.

### Modules
- `Consuming`: the publisher and its headers, and a shared helper that creates an owned topic.
- `DeadLetters` (new): reading and filtering (`DeadLetterBrowser` over `IDeadLetterLog`), requesting (`ReplayRequester`, `ReplayPublisher`), consuming (`ReplayConsumer`, `ReplayProcessor`), and the command (`DeadLetterCommand`, `DeadLetterReport`).
- `Storage`: `ReplayStore` for attempts; `MeasurementWriter` completes an attempt inside its transaction.

`Program.cs` runs the command when the first argument is `dead-letters` and the service otherwise. The command reads `appsettings.json`, user secrets and environment variables like the service does.

### Reading a page
The browser works on a small interface: the retained offset range, the first offset at a time, and reading a range forwards. It walks blocks of 500 dead letters, newest first for lists and oldest first for replays, applies the filter, and stops at the first of: enough results, the read bound, or the end of the range. It returns the offset to continue from. A block-wise filter lets `--open` and replay requests look up attempts for a whole block with one query.

Time filters use Kafka's time index to find the range, with five minutes of tolerance at its end for clocks that disagree, and then compare each dead letter's own timestamp. The Asset filter matches the Asset id in the payload, or the key when the payload has none. For payloads that are not valid Batches, the command reads what it can: schema version, Batch id, Asset id, label and Samples, each optional.

### Command

| Command | Does |
| --- | --- |
| `list [--from T] [--to T] [--asset A] [--batch ID] [--reason R] [--open] [--limit N] [--scan N] [--before OFFSET] [--json]` | one page, newest first |
| `show OFFSET [--full] [--json]` | one dead letter with headers, payload and attempts |
| `replay OFFSET...` or `replay --all [filters] --yes` with `[--operator NAME] [--note TEXT] [--force] [--wait SECONDS]` | requests replays, oldest first, then waits for outcomes |
| `history [OFFSET] [--limit N] [--json]` | attempts, newest first |

`replay --all` without `--yes` prints what it would replay. Listing and showing work without the database and then say that replay history is unavailable. Exit code 0 means that everything asked for happened; for `replay` that is an outcome `stored` for every dead letter it replayed, or an acknowledged publication with `--wait 0`. A preview and an empty selection are 0 as well.

### Requesting a replay
1. Read the dead letter and validate its payload with the Transformer's own validation. Refuse if it fails, or if its Samples are older than the 30 days for which raw Measurements are kept.
2. In one transaction, under an advisory lock for the dead letter, find the attempt that decides where it stands and insert the next one with publication `pending`, or refuse. The deciding attempt is the one that stored the dead letter, or else the latest.
3. Publish with `acks=all` and an idempotent producer, 10 seconds at most.
4. Record `acknowledged` with partition and offset, `failed` with the error when the replay was certainly not written, or `unknown` when it may have been.

| Deciding attempt | New request |
| --- | --- |
| none, publication `failed` or `unknown`, or outcome `rejected` or `partly-stored` | accepted |
| `pending` for less than a minute, or `acknowledged` without an outcome | refused as in progress; `--force` accepts |
| `pending` for a minute or longer (the command was interrupted) | accepted; the old attempt becomes `unknown` with that explanation |
| outcome `stored`, also when a later attempt failed | refused; `--force` accepts |

### Processing a replay
`ReplayConsumer` reads `plant.telemetry.replay` on its own thread with manual commits. `ReplayProcessor` uses the same Tag resolution, Quality and range checks, transformation stage and writer as the live path. It differs in three points: it never writes to the dead-letter topic, it completes the attempt, and it decides about transformations by scope. A replay whose attempt already has an outcome is skipped. This is checked before processing and again, with the row locked, in the storage transaction, so that two overlapping deliveries cannot both store.

The replay path has its own `TagResolver` and `PythonWorker`. Sharing them was tried first: with a script that hangs until its timeout, live labeled Batches waited up to 4.6 seconds behind the replays. With a worker of its own the live latency is the same as without replays.

| Scope | Raw Measurements | Transformation of a labeled Batch | Outcome |
| --- | --- | --- | --- |
| `batch` | stored | runs; replaces a failed run | `stored`; `partly-stored` with unknown Tags or a failed run; `rejected` when no Tag is known |
| `samples` | stored | never | `stored`, `partly-stored` or `rejected` by Tags |
| `transformation` | already stored | runs; replaces a failed run | `stored` when a succeeded run exists afterwards, otherwise `rejected` |

A replay without a known replay id, for example one produced by hand, is processed the same way and logged as untracked.

### Failures while replaying

| Failure | Handling |
| --- | --- |
| Invalid payload | outcome `rejected` with the validation error, offset committed |
| Database error of SQLSTATE class 22, 23 or 42 | outcome `rejected` with the error; repeating it would not help |
| Any other failure while processing, such as a database that is down, a Python worker that cannot start, or a bug | logged and retried with backoff, offset kept, like the live path; later replays wait |
| Kafka error | logged; the consumer starts again after 30 seconds, or after one second when the topic is not known yet |

None of them reaches the host, because an exception that leaves a hosted service would stop live ingestion too. The guide shows how to skip a replay that can never be processed.

### Failed transformations
`TransformationStage` returns the new run record, or the failure that an earlier delivery recorded, so that the handler can dead-letter it again after a restart. The handler publishes the known Samples only, because unknown ones have a dead letter of their own. A failed run with no known Sample has nothing to replay and is not dead-lettered. `MeasurementWriter` replaces a run row only for a replay and only if it is `failed`.

### Permissions

| Who | Kafka | Database |
| --- | --- | --- |
| `list`, `show` | read `plant.telemetry.dlq`, describe group `telemetrix-dead-letters` | select on `dead_letter_replay` (optional) |
| `replay` | also write `plant.telemetry.replay` | select, insert and update on `dead_letter_replay` |
| Transformer with replay | create and read `plant.telemetry.replay`, read group `transformer-replay` | as before, and select and update on `dead_letter_replay`, update on `transformation_run` |

## Risks / Trade-offs

- [A failing script fills the dead-letter topic] → same exposure as unknown Tags today; the guide names the growth, and the fix is the same as for the script.
- [Rollups and workflow results miss late Measurements] → the command prints the refresh statement for the replayed interval, never behind the raw retention, and the guide covers workflow backfills.
- [A second Python worker needs memory] → it starts only when the first labeled Batch is replayed, and the same memory limit applies to it.
- [Reading backwards is slow for old, rare dead letters] → time filters narrow the range through Kafka's index; the read bound keeps each call short.
- [Dead letters from several Transformer instances carry slightly different clocks] → offsets, not times, are the identity and the paging key.
- [An operator runs an older command against a newer service, or the reverse] → the guide runs the command inside the service's container.

## Migration Plan

1. Deploy the new Transformer. Dead letters get the new headers; nothing else changes while `Replay:Enabled` is `false`.
2. Apply `006_dead_letter_replay.sql`, set `Replay:Enabled=true`, restart. The Transformer creates the replay topic, and refuses to start when the table is missing.
3. Roll back by setting `Replay:Enabled=false`. Attempts and unprocessed replays stay; an older Transformer ignores the new headers.

## Test Strategy

- Unit tests with in-memory doubles: paging and filters, request rules, processing by scope, output and escaping, arguments.
- Container tests in `Telemetrix.Integration.Tests`: offsets untouched, the acceptance criteria end to end, publication failure, crash between storage and commit, failed runs, migration and privileges.
- `scripts/Test-M13Replay.ps1` in CI: the documented commands against the Transformer image in a disposable Compose project.
- This machine has no Docker. Container tests run in CI; before that the same code is exercised against librdkafka's mock broker and an embedded PostgreSQL, outside the repository.
