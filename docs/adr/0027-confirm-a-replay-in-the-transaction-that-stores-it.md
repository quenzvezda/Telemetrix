---
status: accepted
---

# Confirm a replay in the transaction that stores it

Migration `006_dead_letter_replay.sql` adds `dead_letter_replay`, one row per replay attempt with the dead letter, attempt number, operator, note, time and destination. Two columns keep apart what is easily confused:

- `publication` is what Kafka told the command: `pending`, then `acknowledged`, `failed` when the replay was certainly not written, or `unknown` when no answer came and it may have been.
- `outcome` is what the Transformer did: empty until it has processed the replay, then `stored`, `partly-stored` or `rejected`, with counts and a reason.

The row is inserted before the publication, so a command that dies leaves a trace. The outcome is written in the transaction that stores the Measurements, so an attempt can never say `stored` without them, nor the reverse. When Kafka delivers a replay twice, the second delivery finds the outcome and stores nothing, also when the cause was fixed in between; the operator replays it again instead. An outcome also proves that the replay was published, whatever the command knew when it ended.

An attempt refers to its dead letter by offset and Kafka timestamp. Offsets start again when the topic is recreated, and an old attempt must not make a new dead letter look recovered.

A request is refused while an earlier attempt is in progress or after any attempt has stored everything; a later attempt that fails does not reopen the dead letter. After a failed or unknown publication it is accepted: if both replays arrive, the second finds everything stored. `--force` overrides that and cannot duplicate a Measurement (ADR-0003).

## Considered Options

- **Treat the acknowledged publication as success** — it only proves that Kafka has the replay, not that anything was stored.
- **Infer the outcome from `measurement` by Batch id** — cannot see a rejection, and cannot tell a replay's Measurements from the original ones.
- **Write the outcome after the storage transaction** — a crash in between leaves stored Measurements shown as unconfirmed, and the redelivery then counts them as already stored.

## Consequences

Replay needs the database; inspection does not. Attempts outlive the dead letters they refer to, which Kafka drops after 30 days. Members of `telemetrix_reader` can read the attempts (ADR-0021).
