# M13 review package: dead-letter inspection and replay

Change: [`add-dead-letter-replay`](../openspec/changes/add-dead-letter-replay/) · Issue: [#11](https://github.com/quenzvezda/Telemetrix/issues/11) · Branch: `m13-add-dead-letter-replay`

On 2026-12-23 the reviewer asked the agent to work on issue #11 on its own, from research to implementation. The choices the issue left open are listed first, because they are the part most worth challenging. M13 was built on a machine without Docker, so everything that needs a container is verified in CI. Final acceptance and archival remain the reviewer's.

## 1. Decisions to review

| Question in the issue | Chosen | ADR | Main alternative rejected |
| --- | --- | --- | --- |
| Operator surface | A command of the Transformer's own binary, `dead-letters`; no page and no new port | [0025](adr/0025-operate-dead-letters-with-a-transformer-command.md) | A web page: #10 is not designed yet, and nothing in the project has a login |
| Permissions | Whoever can run the command has the Transformer's credentials | 0025 | An own login or token |
| Replay destination and ownership | `plant.telemetry.replay`, created and consumed by the Transformer in group `transformer-replay` | [0026](adr/0026-replay-through-a-transformer-owned-topic.md) | Back to `plant.telemetry.raw`, which belongs to the Bridge and carries the live order |
| Order and late arrival | The live stream keeps its order; replayed Samples are late by definition and stored under their source timestamps | 0026 | — |
| Loops, repeats and rate | A rejected replay is recorded, not dead-lettered again; repeats are refused unless forced; at most 10 Batches per second, with a Python worker of its own | 0026, 0027 | A new dead letter per failed replay with an attempt limit |
| Editing payloads | Not supported | 0026 | Audited edits: a payload that is not a Batch has no identity to keep |
| Published versus stored | Two separate facts per attempt; the outcome commits with the Measurements | [0027](adr/0027-confirm-a-replay-in-the-transaction-that-stores-it.md) | Inferring the outcome from stored Measurements |
| Python failures | Failed transformations become dead letters too, and a replay may finish them | [0028](adr/0028-dead-letter-failed-transformations.md) | Leaving them in the database only, as ADR-0018 did until now |

Three things change even when replay stays off:

- Dead letters carry new headers.
- A failing Python script also adds dead letters (last row).
- A Batch whose Asset id or Tag contains a NUL character is dead-lettered. Before, PostgreSQL refused it on every delivery and the Transformer stopped each time. This bug is older than M13 and was found while reviewing it.

## 2. What to read

- `deploy/sql/migrations/006_dead_letter_replay.sql`: once applied to a database you keep, a correction needs a new migration.
- `src/Telemetrix.Transformer/DeadLetters/ReplayProcessor.cs` and `ReplayConsumer.cs`: what a replay does, and why it cannot stop live processing.
- `src/Telemetrix.Transformer/Storage/ReplayStore.cs` and the change in `MeasurementWriter.cs`: attempts and the shared transaction.
- `src/Telemetrix.Transformer/Pipeline/TelemetryBatchHandler.cs` and `Scripting/TransformationStage.cs`: the change in the live path.
- `docs/dead-letters.md`: the operator guide.

## 3. Automated evidence

[CI run 48](https://github.com/quenzvezda/Telemetrix/actions/runs/51247459296) on commit `d778f1b`: all ten checks passed on the first attempt.

| Job | What it shows |
| --- | --- |
| `build-test` | Release build with zero warnings, the unit tests, and the integration tests on a real Kafka and TimescaleDB. Nine of them are new: the acceptance path of issue #11, a failed publication that is repeated, a crash between storage and offset commit, a failing replay beside live Batches, a repaired script, paging and retention on the topic, and attempts that are stored, interrupted or requested by two operators at once. Migration 006 applies twice, and the reader role can read its table |
| `replay-review` | `scripts/Test-M13Replay.ps1`: image build, set-up from the guide, inspection, a replay before the fix, the stored replay, the rollup refresh, no consumer group left behind, no password in the log, and moving the replay group past a replay |
| `delivery-review`, `edge-review` | The Transformer image still runs without the new setting |

## 4. Manual checks

These need Docker and the running pipeline, and take about 15 minutes. Run them from the repository root in PowerShell, in the order given. They create a real mistake, a renamed Tag, and recover from it.

### 4.1 Set up

Follow [Set up](dead-letters.md#set-up) in the operator guide, including the `dead-letters` function. Then:

```powershell
dead-letters list
```

Expected: `No dead letter matches.`, or older dead letters if you had some.

### 4.2 Make a mistake

Rename a Tag and restart the Transformer, which keeps known Tags in memory:

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "UPDATE tag SET name = 'Vibration_old' WHERE asset_id = 'Pump01' AND name = 'Vibration'"
```

```powershell
docker compose -f deploy/docker-compose.yml --profile pipeline restart transformer
```

Wait a minute, then list what is open and look at one of the offsets:

```powershell
dead-letters list --open --reason unknown-tag
```

```powershell
dead-letters show 0
```

Expected: a new dead letter for `Pump01` about every five seconds with scope `samples`, for example `5 of 25`, because the other Tags are still stored. `show` names `Vibration`, the source partition and offset, and prints the payload.

### 4.3 Replay too early, fix, replay

```powershell
dead-letters replay 0 --operator rama
```

Expected: publication `acknowledged` but outcome `rejected` with `unknown Tags: Vibration`, and no additional dead letter for it. Now correct the name; this needs no restart:

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "UPDATE tag SET name = 'Vibration' WHERE asset_id = 'Pump01' AND name = 'Vibration_old'"
```

```powershell
dead-letters replay --all --reason unknown-tag --asset Pump01
```

```powershell
dead-letters replay --all --reason unknown-tag --asset Pump01 --operator rama --note "renamed the Tag back" --yes
```

Expected: the first command shows the dead letters and ends with `Nothing was replayed`. The second ends with every one of them `stored`. Offset 0 now has two attempts:

```powershell
dead-letters history 0
```

### 4.4 Nothing is missing, nothing is duplicated

```powershell
docker compose -f deploy/docker-compose.yml exec timescaledb psql -U telemetry -d telemetry -c "SELECT date_trunc('minute', time) AS minute, count(*) FROM measurement JOIN tag USING (tag_id) WHERE asset_id = 'Pump01' AND name = 'Vibration' AND time > now() - INTERVAL '15 minutes' GROUP BY 1 ORDER BY 1"
```

Expected: about 60 Measurements in every full minute, also in those of the mistake. Replay one again:

```powershell
dead-letters replay 0
```

```powershell
dead-letters replay 0 --force
```

Expected: the first is refused because an attempt already stored it. The second reports its Samples under `ALREADY`, and the counts of the SQL query do not change.

### 4.5 The live stream did not notice

Open the [consumer groups in Kafka UI](http://localhost:8080/ui/clusters/local/consumer-groups). Expected: group `transformer` with a lag near 0 and group `transformer-replay` beside it. There is no group for the command.

### 4.6 A payload that cannot be replayed

In Kafka UI, open the topic `plant.telemetry.raw`, choose **Produce Message**, and send key `Pump01` with value `{broken`. Then:

```powershell
dead-letters list --reason invalid-json
```

Expected: one dead letter with scope `batch`. `show` prints the payload `{broken`, and `replay` refuses it as `still not a valid Batch`.

### 4.7 A failing script (only if you use Python transformations)

Break a registered script, restart the Transformer and wait for a dead letter with reason `transformation-failed`. Repair the script, restart, and replay it. Expected: outcome `stored`, the derived Measurements exist, and `transformation_run` shows `succeeded` with the new script version.

## 5. Known limitations

- There is no page and no login. The command is for people who can already reach the Transformer's container.
- Samples of a labeled Batch that were rejected for an unknown Tag are stored by a replay, but not transformed.
- Rollups and workflow results older than an hour need the refresh or backfill described in the guide.
- A failing script adds one dead letter per labeled Batch until it is fixed.
- Dead letters written before M13 show no source location and an unknown total, but can be replayed.
