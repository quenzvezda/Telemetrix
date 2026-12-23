# Tasks

On 2026-12-22 the reviewer chose one serving container, SQLite metadata, polling with a watermark, and dedicated analysis tables. The remaining details in `design.md` are the agent's recommendations, for review with this plan.

The same day the reviewer limited this implementation to source code and unit tests that run on a machine without Docker. Container tests are not run, so a task whose verification needs Docker or TimescaleDB stays unchecked, with a note on what exists, until someone runs that verification.

Later that day the reviewer approved writing the container tests and the smoke test, to be run by CI instead of on the local machine.

## 1. Decisions

- [x] 1.1 Record ADR-0022 (optional Prefect bundle), ADR-0023 (watermark polling) and ADR-0024 (analysis tables and writer role), the CONTEXT.md terms (Workflow, Window, Watermark, Analysis result) and FR-60–FR-63 in the design document; verify `npx -y @fission-ai/openspec@1.14.3 validate add-prefect-workflows --strict` passes

## 2. Orchestration bundle

- [x] 2.1 Add the runner image, `serve.py` with flow discovery, a minimal flow, and the `workflows` profile with a persistent server; verify by starting the profile that a run of the mounted flow completes on `http://localhost:4200`, and by unit tests that a broken flow file is logged and skipped
  - Status 2026-12-23: Passed in CI run 45: `workflows-review` and the unit tests.
- [x] 2.2 Fail fast on missing workflow settings and keep the default stack unchanged; verify the runner exits naming `WORKFLOWS_DB_PASSWORD`, and that `docker compose -f deploy/docker-compose.yml config --services` without the profile and without the setting succeeds and lists no workflow service
  - Status 2026-12-23: Passed in CI run 45: `workflows-review`.
- [x] 2.3 Write the README sections on starting, stopping, adding flows and dependencies, and cleanup; verify each documented command runs as written
  - Status 2026-12-23: Passed in CI run 45: `workflows-review` runs the documented commands under its own project name.

## 3. Result storage

- [x] 3.1 Add `005_analysis.sql` with both tables and the writer role; verify with a .NET integration test that it applies twice, that the writer can upsert results and watermarks but cannot write `measurement` or delete results, and that a reader can only select them
  - Status 2026-12-22: Passed in CI run 44: `AnalysisMigrationTests`.
- [ ] 3.2 Document creating the workflow login and its password in the README and `deploy/.env.example`; verify the runner connects with a login created by following those steps
  - Status 2026-12-23: Written. CI connects with a login created by these steps, except that it sets the password without the prompt. Open: the prompt, in `docs/m12-review.md` section 4.1.

## 4. Windowed analysis

- [x] 4.1 Add window arithmetic, watermark planning and the outlier statistics as pure functions; verify unit tests cover boundaries, the settle delay, the first run, the lookback, the run limit, Bad and null values, fewer than ten values and zero deviation
- [x] 4.2 Add the transactional window writer and the scheduled flow with retries and a run summary; verify integration tests against TimescaleDB cover missed windows, an ingestion outage longer than the lookback, one lagging Asset, a late Measurement, a crash between windows and an unreachable database whose error shows no password
  - Status 2026-12-22: Passed in CI run 44: `test_processing_database.py` and `test_flow_database.py`.
- [x] 4.3 Add the backfill deployment; verify integration tests cover a repeated backfill, an unchanged watermark, a concurrent scheduled run on the same window, an interval beyond retention, a naive time and a window without Measurements
  - Status 2026-12-22: Passed in CI run 44: `test_processing_database.py` and `test_flow_database.py`.
- [x] 4.4 Document the schedule, watermark, lookback, late data, backfill, retry and overlap behaviour with example SQL for the results; verify the SQL runs as a reader login
  - Status 2026-12-22: Passed in CI run 44: `test_documented_queries_run_as_a_reader`.

## 5. Milestone verification

- [x] 5.1 Add `scripts/Test-M12Workflows.ps1` and the `python-workflows` CI job (unit, integration and bundle smoke test, including a runner killed mid-run and a restart that keeps history); verify the job passes on the PR
  - Status 2026-12-23: Passed in CI run 45. The smoke test is its own job, `workflows-review`.
- [ ] 5.2 Verify the M12 "Done when" criterion on the running pipeline, including that Measurements keep arriving while the bundle is stopped; record measured resource use and the review package in `docs/m12-review.md`, with the deferred M11 checks (`add-query-sdk` task 6.1) as its first part, run the full Release .NET suite with zero warnings and open the PR
  - Status 2026-12-23: Written: the review package with the resource use measured in CI. The full Release .NET suite passed in CI and the PR is open. Open: the manual checks in `docs/m12-review.md` section 4.
