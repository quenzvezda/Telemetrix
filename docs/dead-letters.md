# Inspect and replay dead letters

The Transformer sets aside what it cannot process on the Kafka topic `plant.telemetry.dlq` instead of blocking the stream. The `dead-letters` command shows what is there and replays it after you have fixed the cause. Decisions: [ADR-0025](adr/0025-operate-dead-letters-with-a-transformer-command.md) to [ADR-0028](adr/0028-dead-letter-failed-transformations.md).

## What a dead letter covers

| Scope | Meaning | Reasons |
| --- | --- | --- |
| `batch` | Nothing of the Batch was stored | `invalid-json`, `schema-violation`, `unsupported-schema-version` |
| `samples` | Only these Samples were rejected; the rest of the Batch was stored | `unknown-tag` |
| `transformation` | The Samples are stored; the output of the Python script is missing | `transformation-failed` |

## Set up

Listing and showing need only Kafka. Replaying, and `list --open`, need a table and a setting:

1. Review the migrations and apply them. `006_dead_letter_replay.sql` adds the table. The command runs every file in `deploy/sql/migrations`, so if you have not applied them before, also read `001_rollups_and_retention.sql`: it drops raw Measurements after 30 days.

   ```powershell
   docker compose -f deploy/docker-compose.yml --profile migrations run --rm db-migrate
   ```

2. Set `DEAD_LETTER_REPLAY_ENABLED=true` in `deploy/.env` and recreate the Transformer. It creates the topic `plant.telemetry.replay` and processes replays for as long as the setting stays on. Without the table it refuses to start and names the migration.

   ```powershell
   docker compose -f deploy/docker-compose.yml --profile pipeline up -d --build transformer
   ```

The command is part of the Transformer, so run it in its container. This shortens it for the current PowerShell window:

```powershell
function dead-letters { docker compose -f deploy/docker-compose.yml exec transformer dotnet Telemetrix.Transformer.dll dead-letters @args }
```

For a Transformer started with `dotnet run`, set `Replay__Enabled=true` for it, and run the command as `dotnet run --project src/Telemetrix.Transformer -c Release --no-build -- dead-letters ...` with the same `ConnectionStrings__Telemetry`.

## Find out what was rejected

```powershell
dead-letters list
```

```text
OFFSET  REJECTED (UTC)        REASON       SCOPE    ASSET   BATCH                                 SAMPLES  REPLAY
18      2026-12-23T05:00:18Z  unknown-tag  samples  Pump01  0199c1f0-6d2e-7c3a-9b11-5e2f0a7d4c88  1 of 7   -
17      2026-12-23T05:00:13Z  unknown-tag  samples  Pump01  0199c1f0-59a6-7d21-8f0e-0b7a3c1d9e42  1 of 7   #1 stored
```

Narrow it with `--asset`, `--batch`, `--reason`, `--from` and `--to`, or show only what is still to do with `--open`:

```powershell
dead-letters list --open --reason unknown-tag --asset Pump01 --from 2026-12-23T00:00:00Z
```

Times are rejection times and need `Z` or an offset. Kafka has no index for these filters, so a call reads at most 10,000 dead letters (`--scan`) and prints how to continue. A time range is the fastest way to reach old ones.

One dead letter with its key, headers, payload and earlier replays:

```powershell
dead-letters show 18
```

`--json` prints a list, a dead letter or a history for scripts, including the exact payload as `payloadBase64`.

## Fix the cause, then replay

| Reason | What to fix | Then |
| --- | --- | --- |
| `unknown-tag` | Add the Tag under the name in the dead letter; the error lists the names. For a new Asset, add its `asset` row first. | Replay. The Transformer finds a new Tag without a restart. |
| `transformation-failed` | Fix the script or its registry entry, then restart the Transformer. | Replay. The Samples stay as they are, and the derived Measurements are added. |
| `unsupported-schema-version` | Upgrade the Transformer to a version that supports it. | Replay with the new version. |
| `schema-violation`, `invalid-json` | Fix the producer. | These payloads cannot be replayed. The command refuses them, and payloads cannot be edited. |

If the source sent a wrong Tag name, correct it there for new telemetry. The dead letters keep the wrong name, so they can only be stored under a Tag of that name.

For example, after a new sensor `Torque` was connected before its Tag existed:

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "INSERT INTO tag (asset_id, name, unit, min_valid, max_valid) VALUES ('Pump01', 'Torque', 'Nm', 0, 200)"
```

```powershell
dead-letters replay 18 --operator rama --note "added Tag Torque"
```

To replay everything that matches a filter, look first and confirm with `--yes`:

```powershell
dead-letters replay --all --reason unknown-tag --asset Pump01
```

```powershell
dead-letters replay --all --reason unknown-tag --asset Pump01 --operator rama --note "added Tag Torque" --yes
```

This takes the oldest first, at most 100 per call (`--limit`). It skips what is already stored, in progress, still invalid or older than 30 days. As long as it prints `continue with --after ...`, run it again with that value. Then check `dead-letters list --open`: what was rejected again is still there, and its detail says why.

## Read the result

A replay has two separate results. Only the second one says that data was stored.

| Publication | Kafka's answer to the command |
| --- | --- |
| `pending` | not known yet; after a minute the command must have been interrupted |
| `acknowledged` | Kafka has the replay |
| `failed` | Kafka does not have it; the error is shown and you can replay again |
| `unknown` | Kafka did not answer in time and may have it; replaying again is safe |

| Outcome | What the Transformer did |
| --- | --- |
| `not confirmed` | nothing yet: do not count these Samples as stored |
| `stored` | everything is stored |
| `partly-stored` | some Tags are still unknown, or the script failed; see the detail |
| `rejected` | nothing new was stored; see the detail |

`STORED`, `ALREADY` and `REJECTED` count Measurements stored by this attempt, Measurements that were there before, and Samples that were rejected. The outcome is saved in the same database transaction as the Measurements.

The command waits 30 seconds for the next outcome (`--wait`). Look up attempts later with:

```powershell
dead-letters history 18
```

Exit code 0 of a replay means that every dead letter it replayed is stored. With `--wait 0` it only means that Kafka has them. A preview without `--yes`, or nothing to replay, is also 0.

## Rules that protect the data

- **No duplicates.** A replay keeps its Batch id and source timestamps. A Measurement that exists is not stored again.
- **No loops.** A replay that is rejected again does not create another dead letter. The original stays, and nothing is replayed by itself.
- **No accidental repeats.** A stored or running replay is refused. `--force` overrides that for single offsets. Once stored, a dead letter stays done, whatever a later attempt does.
- **Live data first.** Replays use their own topic, consumer group and Python worker, one Batch at a time and at most 10 per second (`Replay:MaxBatchesPerSecond`). Live Batches do not wait for them, and the offsets of group `transformer` do not move.
- **Late by definition.** Replayed Samples are stored after newer ones, under their own source timestamps. The order of live Batches is not affected.
- **Current Tag settings.** The valid range at the time of the replay decides the Quality. After changing the range of an existing Tag, restart the Transformer first.
- **Whole Batches for scripts.** Rejected Samples of a labeled Batch are stored but not transformed on their own. A run that succeeded is never replaced. A failed one that a replay replaces stays on record, see [where a Measurement comes from](lineage.md#after-deployments-crashes-and-replays).

## After a replay of old data

- **Rollups** are refreshed for the last hour only. The command prints the statement for the replayed time range, also in `history` of that dead letter. Run exactly that range as the database owner:

  ```powershell
  docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "CALL refresh_continuous_aggregate('measurement_1m', '2026-12-23T05:00:00Z', '2026-12-23T05:01:00Z')"
  ```

  Never widen the range to more than 30 days ago. A refresh recomputes the rollups of all Tags from raw Measurements, and those are dropped after 30 days, so it would erase rollups that are kept for a year. If it reports a concurrent refresh, run it again.

- **Workflow results** older than one hour need a [backfill](../deploy/workflows/README.md#backfill) for the same time range.

## Retention

| What | Kept | Afterwards |
| --- | --- | --- |
| Dead letter | 30 days, sometimes some days longer | It cannot be shown or replayed. |
| Published replay | 7 days in its topic | If the Transformer never processed it, replay it again with `--force`. |
| Attempts | until you delete them | They still name the dead letter, Batch and operator. |
| Measurements | 30 days by source time (migration 001) | A replay with older Samples is refused, because they would be dropped again. `--force` stores them until the next retention run. Do not run the migrations or refresh rollups for that time in between: both would erase old rollups. |

A script or Tag that fails for every Batch adds a dead letter for each of them, about 700 an hour for one Asset at default settings. Fix it soon to keep the list readable.

## Permissions

There is no login of its own: whoever can run the command has the Transformer's Kafka and database access. The development Kafka has no access control. On a secured cluster grant:

| Who | Kafka | Database |
| --- | --- | --- |
| `list`, `show` | read `plant.telemetry.dlq`, describe group `telemetrix-dead-letters` | select on `dead_letter_replay` (optional) |
| `replay` | also write `plant.telemetry.replay` | select, insert and update on `dead_letter_replay` |
| Transformer | create and read `plant.telemetry.replay`, read group `transformer-replay` | as before, and select and update on `dead_letter_replay`, delete on `transformation_run`, select and insert on `transformation_run_history` |

Members of `telemetrix_reader` can read `dead_letter_replay`, for example for a report. Give `--operator` your name: inside the container the default is the container's user.

## When something is stuck

| You see | Do |
| --- | --- |
| `published, not confirmed` | Check that the Transformer runs with replay enabled and look in its log for `Replay`. It continues where it stopped, so do not replay again. |
| Log: `Replay at offset ... failed; keeping its offset and trying again` | The same entry holds the cause, for example a database that is down or a Python worker that cannot start. Later replays wait behind it and continue once it is fixed; live data is not affected. |
| Log: `Replay stopped; starting again in 30 seconds` | Kafka reported an error to the replay consumer. If it repeats, the same entry holds the cause. |
| `the topic plant.telemetry.replay does not exist` | Start the Transformer with `DEAD_LETTER_REPLAY_ENABLED=true` and leave it on, then replay again. |
| `attempt 1 is being published` | Wait a minute. An interrupted attempt then becomes `unknown` and a new one is accepted. |
| `Replay history is not available` | Apply migration 006 or check the database. Listing and showing still work. |
| `no longer retained` | The payload is gone from Kafka. Recover it from the source, if it keeps history. |

If one replay can never be processed and blocks the others, skip it: stop the Transformer, move its replay group past the offset in the log (here 42, so 43), and start it again. The skipped attempt stays `not confirmed`. The second command prints the new offset. If it says `Assignments can only be reset if the group 'transformer-replay' is inactive`, wait a minute and repeat it.

```powershell
docker compose -f deploy/docker-compose.yml --profile pipeline stop transformer
```

```powershell
docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group transformer-replay --topic plant.telemetry.replay --reset-offsets --to-offset 43 --execute
```

```powershell
docker compose -f deploy/docker-compose.yml --profile pipeline start transformer
```

The Transformer counts processed replays in the metric `telemetrix.replays.processed` by outcome, and logs each with its `replayId`, `batchId` and `assetId`.
