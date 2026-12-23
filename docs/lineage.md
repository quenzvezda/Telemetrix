# Where a Measurement comes from

A Python transformation turns Samples into derived Measurements such as `TemperatureF`. For each of them the database knows the Batch and the source Samples it was made from, the script that calculated it, and the parameters that script was given. This guide shows how to read that trail, called lineage, and how to calculate a value again. Decisions: [ADR-0029](adr/0029-record-what-ran-by-content-digest.md) to [ADR-0031](adr/0031-read-lineage-through-the-query-sdk.md).

## Set up

Lineage is recorded by itself as soon as [transformations](../deploy/transformations/README.md) are enabled. Coming from an earlier version, do this once:

1. Make sure that no script and no `parameters` in `registry.json` hold a secret. Both are stored as they are, and every login in `telemetrix_reader` can read them.

2. Review `007_transformation_lineage.sql` and apply the migrations. Do this before you deploy the new Transformer: with scripting enabled it refuses to start without the migration and names it.

   ```powershell
   docker compose -f deploy/docker-compose.yml --profile migrations run --rm db-migrate
   ```

   ```powershell
   docker compose -f deploy/docker-compose.yml --profile pipeline up -d --build transformer
   ```

3. To read lineage, install the [Query SDK](../sdk/python/README.md) 0.2 and use a login in the `telemetrix_reader` role.

   ```powershell
   pip install ./sdk/python
   ```

## Explain a Measurement

```powershell
python sdk/python/examples/explain_measurement.py --asset Tank01 --tag TemperatureF
```

This takes the latest Measurement of the last hour. `--quality uncertain` takes the latest one of that Quality, and `--at` names one by its exact time. A temperature that was converted from Celsius:

```text
Tank01 TemperatureF = 77 degF, GOOD at 2026-12-23T08:00:00+00:00
  Batch 0199c1f0-6d2f-7a10-8c52-3b7f91d2e4aa, stored 2026-12-23T08:00:05.031442+00:00
  Transformation celsius-to-fahrenheit, run 1 succeeded, calculated 2026-12-23T08:00:05.012208+00:00
  Script sha256:b9bf2a6d3c699caa171d1c84862ae80cadc5f6219ba0ad2780ceecab6841ef3e
  Parameters {"sourceUnit": "degC", "suffix": "F"}
  Python 3.12.3 on linux-x86_64-glibc2.39
  Quality GOOD: the worst Quality of its source Samples
  Made from
    Tank01 Temperature = 25 degC, GOOD at 2026-12-23T08:00:00+00:00, status 0x00000000: modified
```

An outlier. The pump reported 79 m3/h with a good status code, but the value before it was 52, and `pump-cleaning` accepts a step of at most 15. It flagged the Sample and held 52, so the cleaned value is only Uncertain:

```powershell
python sdk/python/examples/explain_measurement.py --asset Pump01 --tag FlowRateClean --quality uncertain
```

```text
Pump01 FlowRateClean = 52 m3/h, UNCERTAIN at 2026-12-23T08:00:02.123456+00:00
  ...
  Parameters {"tags": {"FlowRate": {"output": "FlowRateClean", "maxStep": 15}, ...}}
  Quality UNCERTAIN: the script flagged a source Sample
  Made from
    Pump01 FlowRate = 79 m3/h, GOOD at 2026-12-23T08:00:02.123456+00:00, status 0x00000000: flagged, step +27 exceeds 15; held 52
```

It works for raw Measurements too. `--tag FlowRate` at the same time shows the disposition of the raw Sample and what was made from it. The raw Measurement itself is never changed.

In your own code, `client.lineage(tag_id, time)` returns the same as [typed objects](../sdk/python/README.md#lineage).

## How Quality is decided

Each stage can only lower the Quality. The lineage names the one that decided it.

| Stage | Applies to | Result | Shown as |
| --- | --- | --- | --- |
| Status code | raw | highest two bits `00` Good, `01` Uncertain, `10` or `11` Bad | `status-code` |
| No value | raw | Bad | `no-value` |
| Valid range of the Tag | raw | Bad when outside | `range` |
| Source Samples | derived | the worst of them | `inputs` |
| Flag of the script | derived | Uncertain when a source Sample is flagged | `flagged-input` |
| `quality` in the script's output | derived | as given | `script` |
| Valid range of the derived Tag | derived | Bad when outside | `range` |

Unit and valid range in the lineage are those that applied when the script ran, whatever the `tag` row says today.

## Calculate it again

```powershell
python sdk/python/examples/explain_measurement.py --asset Tank01 --tag TemperatureF --reproduce
```

```text
  Reproduced: 77 degF, GOOD, the same as stored
    python: recorded 3.12.3, here 3.13.1
```

This runs the stored script on your computer with the stored input and parameters. Do it only if you trust everyone who can deploy scripts to the Transformer. The indented lines name what differs from the Python that calculated the stored value: usually harmless, and the first thing to look at when the result is not the same.

A result can be repeated when the script keeps to its [contract](../deploy/transformations/README.md#writing-a-script). Files, clocks, random numbers and network answers that a script uses against it are not recorded, and neither are libraries outside Python.

## After deployments, crashes and replays

- **Script versions.** The version is the digest of the script. Its text is kept, so two versions can be compared long after the file has changed. A Measurement keeps the version that calculated it.
- **Parameters.** Changing only `parameters` or `outputs` keeps the script version and creates a new definition.
- **Crashes.** Measurements and lineage are written in one transaction. A calculation that was not stored leaves no trace; the Batch is delivered and calculated again.
- **Replays.** When a [replay](dead-letters.md) finishes a failed run, the new run gets the next number and the id of the replay. The failed one stays on record with its version and error, and the example lists it.
- **The same Sample in two Batches.** The first Batch stores the Measurement, and the lineage is that of the first Batch. If only the second one was transformed, the lineage shows the value its script received, which can differ from the raw Measurement.
- **Three times.** `time` is when the plant measured, `calculated_at` when the script ran, and `ingested_at` when the result was stored.

## When source Samples are missing

| State | Meaning | What you can still see |
| --- | --- | --- |
| `expired` | The input was dropped after 30 days. | run, script and parameters |
| `failed` | The run failed, so nothing was derived. | reason and error; the input is in the [dead letter](dead-letters.md) for 30 days |
| `not-recorded` | The run was stored before migration 007, or its row was deleted. | script version, and its text if that version ran again later |
| `not-transformed` | No script received the Sample: its Batch has no label, scripting was off, or a replay stored it later. | the Measurement and its Batch id, but not its raw status code |

## Retention and size

| What | Kept | Size at default settings |
| --- | --- | --- |
| Input and output of a run, `transformation_evidence` | 30 days by source time, like the Measurements it explains | 38 MB a day for a transformed Asset with five Tags, 40 % of its Measurements |
| Runs, `transformation_run`, and replaced ones, `transformation_run_history` | until you delete them | 9 MB a day for each transformed Asset |
| Scripts and definitions | until you delete them | a few kB for each deployment that changes something |

Evidence is dropped by its own daily job, so it can go up to a day before or after the Measurements. Assets without a transformation add nothing.

Do not delete runs of the last 40 days. A Batch that Kafka delivers again, or a dead letter that is replayed, would be transformed a second time. To drop runs that are older than a year, run this as the database owner:

```sql
DELETE FROM sample_disposition d USING transformation_run r
WHERE r.batch_id = d.batch_id AND r.label = d.label AND r.processed_at < now() - INTERVAL '1 year';
DELETE FROM transformation_run WHERE processed_at < now() - INTERVAL '1 year';
DELETE FROM transformation_run_history WHERE replaced_at < now() - INTERVAL '1 year';
```

## Access

Members of `telemetrix_reader` can read everything described here and change none of it. The Transformer writes it as the database owner. The owner cannot change it by mistake either: the database refuses to update a run, and it refuses a script or definition whose text does not match its digest.

## The same in SQL

The trail of the latest `TemperatureF`, one line per source Sample:

```sql
SELECT m.time, m.value, m.quality, r.label, r.run_number, r.script_version, d.document #> '{context,parameters}' AS parameters,
       s.sample ->> 'tag' AS source_tag, s.sample ->> 'value' AS source_value, s.sample ->> 'unit' AS source_unit,
       s.sample ->> 'sourceTimestamp' AS source_time, s.sample ->> 'statusCode' AS status_code
FROM (SELECT m.*, t.name, t.derived_by FROM measurement m JOIN tag t USING (tag_id)
      WHERE t.asset_id = 'Tank01' AND t.name = 'TemperatureF' ORDER BY m.time DESC LIMIT 1) m
JOIN transformation_run r ON r.batch_id = m.batch_id AND r.label = m.derived_by
JOIN transformation_definition d USING (definition_id)
JOIN transformation_evidence e ON e.batch_id = r.batch_id AND e.label = r.label
CROSS JOIN LATERAL json_array_elements(e.output -> 'samples') AS o(sample)
CROSS JOIN LATERAL json_array_elements_text(o.sample -> 'inputs') AS i(position)
CROSS JOIN LATERAL (SELECT e.input -> 'samples' -> i.position::int AS sample) AS s
WHERE o.sample ->> 'tag' = m.name AND (o.sample ->> 'time')::timestamptz = m.time;
```

What has been deployed, newest first:

```sql
SELECT recorded_at, label, script_version, document #>> '{runtime,python}' AS python, document #> '{context,parameters}' AS parameters
FROM transformation_definition ORDER BY recorded_at DESC;
```

The text of a version is `source` in `transformation_script`. The two documents, `input` and `output`, are described in the [design](../openspec/changes/add-transformation-lineage/design.md#evidence-documents). They may change with a new version of the SDK, so prefer the SDK in code you keep.

## Results of workflows

Results in `tag_window_analysis` ([post-storage workflows](../deploy/workflows/README.md)) are not part of this. They are calculated from stored Measurements and replaced when a window is repeated. Their own columns say how they came about: `analysis` and `analysis_version` name the code, `window_start` and `window_seconds` the Measurements that went in, and `flow_run_id` the run in Prefect. To go further back, trace a Measurement of that window.
