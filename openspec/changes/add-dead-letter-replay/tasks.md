# Tasks

On 2026-12-23 the reviewer asked the agent to work on issue #11 on its own, from research to implementation, so the task groups are not interrupted by review checkpoints. The development machine has no Docker: a task whose verification needs containers is ticked only after CI has run it.

## 1. Decisions

- [x] 1.1 Record ADR-0025 to ADR-0028, the CONTEXT.md terms (Dead-letter, Replay, Attempt) and FR-70 to FR-73 in the design document; verify `npx -y @fission-ai/openspec@1.14.3 validate add-dead-letter-replay --strict` passes

## 2. Dead letters with context

- [ ] 2.1 Add scope, source location and Sample total to dead letters of unknown Tags and invalid Batches; verify unit tests cover every header and `DeadLetterTests` reads them back from Kafka
- [ ] 2.2 Dead-letter failed transformations, also after a restart between storage and acknowledgement; verify unit tests cover new, redelivered and empty cases and an integration test finds both dead letters of a mixed Batch
- [x] 2.3 Dead-letter Batches whose Asset id or Tag contains a NUL character, which PostgreSQL refuses on every delivery; verify unit tests cover both

## 3. Inspection

- [x] 3.1 Add the dead letter model and bounded paging with filters; verify unit tests cover both directions, both bounds, time ranges, malformed payloads and dead letters from earlier versions
- [ ] 3.2 Read `plant.telemetry.dlq` without a consumer group; verify an integration test shows that offsets and groups are unchanged and that an expired offset is reported
- [x] 3.3 Add `dead-letters list` and `show`; verify unit tests cover arguments, table and JSON output, escaping of control characters and a missing database

## 4. Replay

- [ ] 4.1 Add `006_dead_letter_replay.sql` and the attempt store with the request rules; verify unit tests cover every row of the rule table and integration tests cover two concurrent requests, a second migration run and read access for `telemetrix_reader`
- [ ] 4.2 Add the replay topic, the publisher and the requester; verify integration tests cover an unchanged key, payload and headers and a failed publication that can be repeated
- [ ] 4.3 Add the replay consumer and processor with the outcome in the storage transaction; verify unit tests cover every scope and failure class, and integration tests cover a missing Tag, a repeated rejection, a crash before the offset commit and live processing beside a failing replay
- [ ] 4.4 Let a replay finish a failed transformation; verify integration tests cover a fixed script, a run that already succeeded and Samples that must not be transformed
- [x] 4.5 Add `dead-letters replay` and `history`; verify unit tests cover confirmation, waiting, exit codes and refused requests

## 5. Operation

- [ ] 5.1 Add `Replay` settings to Compose and `deploy/.env.example`, and the operator guide `docs/dead-letters.md` with retention, permissions, manual recovery steps, late data and expected outcomes; verify the default stack starts without the new setting
- [ ] 5.2 Add `scripts/Test-M13Replay.ps1` and CI job `replay-review`, which run the documented commands against the Transformer image; verify the job passes on the PR

Status 2026-12-23: 2.1, 2.2, 3.2, 4.1 to 4.4, 5.1 and 5.2 are written; their container tests have not run on a real Kafka or TimescaleDB yet, only against local stand-ins. They stay open until CI has run them.

## 6. Milestone verification

- [ ] 6.1 Run the full Release .NET suite with zero warnings and all CI jobs, and record the evidence in `docs/m13-review.md`
- [ ] 6.2 Verify the M13 "Done when" criterion on the running pipeline by hand, following `docs/m13-review.md`
