using System.Collections.Concurrent;
using Dapper;
using Npgsql;
using NpgsqlTypes;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Storage;

public sealed class MeasurementWriter(NpgsqlDataSource dataSource, ILogger<MeasurementWriter> logger,
    TransformerMetrics? metrics = null, TimeProvider? timeProvider = null) : IMeasurementWriter
{
    // Definitions this process has stored, so that only the first run of each one writes it (ADR-0029).
    private readonly ConcurrentDictionary<string, bool> storedDefinitions = new(StringComparer.Ordinal);

    public Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples,
        CancellationToken cancellationToken) => WriteAsync(batchId, samples, null, cancellationToken);

    public async Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
        CancellationToken cancellationToken) => await WriteAsync(batchId, samples, transformation, false, null, cancellationToken) ?? 0;

    public async Task<bool> WriteReplayAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
        ReplayReceipt? receipt, CancellationToken cancellationToken) =>
        await WriteAsync(batchId, samples, transformation, true, receipt, cancellationToken) is not null;

    private async Task<int?> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
        bool replaceFailedRun, ReplayReceipt? receipt, CancellationToken cancellationToken)
    {
        if (samples.Count == 0 && transformation is null && receipt is null) return 0;
        try { return await StoreAsync(batchId, samples, transformation, replaceFailedRun, receipt, cancellationToken); }
        catch
        {
            // A definition that was deleted in the meantime would make every retry fail; the next one writes it again.
            storedDefinitions.Clear();
            throw;
        }
    }

    private async Task<int?> StoreAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
        bool replaceFailedRun, ReplayReceipt? receipt, CancellationToken cancellationToken)
    {
        var clock = timeProvider ?? TimeProvider.System;
        var started = clock.GetTimestamp();

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (receipt is not null && await ReplayStore.IsCompletedAsync(connection, transaction, receipt.ReplayId, cancellationToken)) return null;
        // The first durable run record is final: a redelivery or a newer script version adds no derived rows. Only an
        // operator's replay may replace a run that failed.
        var recorded = transformation is not null && await RecordRunAsync(connection, transaction, batchId,
            transformation, replaceFailedRun, receipt?.ReplayId, cancellationToken);
        var staged = recorded && transformation!.Derived.Count > 0 ? [.. samples, .. transformation.Derived] : samples;

        var inserted = 0;
        if (staged.Count > 0)
        {
            await connection.ExecuteAsync(new CommandDefinition("""
                CREATE TEMP TABLE measurement_stage
                (LIKE measurement INCLUDING DEFAULTS, sample_order integer NOT NULL) ON COMMIT DROP
                """, transaction: transaction, cancellationToken: cancellationToken));

            await using (var importer = await connection.BeginBinaryImportAsync("""
                COPY measurement_stage (time, tag_id, value, quality, batch_id, sample_order)
                FROM STDIN (FORMAT BINARY)
                """, cancellationToken))
            {
                for (var index = 0; index < staged.Count; index++)
                {
                    var sample = staged[index];
                    await importer.StartRowAsync(cancellationToken);
                    await importer.WriteAsync(sample.SourceTimestamp.ToUniversalTime(), NpgsqlDbType.TimestampTz, cancellationToken);
                    await importer.WriteAsync(sample.TagId, NpgsqlDbType.Integer, cancellationToken);
                    if (sample.Value is { } value)
                        await importer.WriteAsync(value, NpgsqlDbType.Double, cancellationToken);
                    else
                        await importer.WriteNullAsync(cancellationToken);
                    await importer.WriteAsync((short)sample.Quality, NpgsqlDbType.Smallint, cancellationToken);
                    await importer.WriteAsync(batchId, NpgsqlDbType.Uuid, cancellationToken);
                    await importer.WriteAsync(index, NpgsqlDbType.Integer, cancellationToken);
                }
                await importer.CompleteAsync(cancellationToken);
            }

            inserted = await connection.ExecuteAsync(new CommandDefinition("""
                INSERT INTO measurement (time, tag_id, value, quality, batch_id, ingested_at)
                SELECT time, tag_id, value, quality, batch_id, ingested_at
                FROM measurement_stage ORDER BY sample_order
                ON CONFLICT (tag_id, time) DO NOTHING
                """, transaction: transaction, cancellationToken: cancellationToken));
        }
        if (recorded && transformation!.Dispositions.Count > 0)
            await RecordDispositionsAsync(connection, transaction, batchId, transformation, cancellationToken);
        if (recorded && transformation!.Evidence is { } evidence)
            await RecordEvidenceAsync(connection, transaction, batchId, transformation.Label, evidence, cancellationToken);
        if (receipt is not null)
            await ReplayStore.CompleteAsync(connection, transaction, receipt, inserted, staged.Count - inserted, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        if (transformation?.Definition is { } definition) storedDefinitions[definition.Id] = true;
        metrics?.WriteCompleted(inserted, clock.GetElapsedTime(started));
        logger.LogInformation("Stored batch {BatchId}: staged={StagedCount}, inserted={InsertedCount}, duplicates={DuplicateCount}, derived={DerivedCount}",
            batchId, staged.Count, inserted, staged.Count - inserted, recorded ? transformation!.OutputCount : 0);
        return inserted;
    }

    private async Task<bool> RecordRunAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid batchId,
        TransformationRecord run, bool replaceFailedRun, Guid? replayId, CancellationToken cancellationToken)
    {
        var replaced = replaceFailedRun
            ? await MoveFailedRunAsync(connection, transaction, batchId, run.Label, cancellationToken) : null;
        if (run.Definition is { } definition && !storedDefinitions.ContainsKey(definition.Id))
            await RecordDefinitionAsync(connection, transaction, definition, cancellationToken);
        return await connection.ExecuteAsync(new CommandDefinition("""
            INSERT INTO transformation_run (batch_id, label, asset_id, script_version, definition_id, status, reason, error,
                input_count, unchanged_count, modified_count, flagged_count, rejected_count, output_count, duration_ms,
                calculated_at, run_number, replay_id)
            VALUES (@BatchId, @Label, @AssetId, @ScriptVersion, @DefinitionId, @Status, @Reason, @Error,
                @InputCount, @UnchangedCount, @ModifiedCount, @FlaggedCount, @RejectedCount, @OutputCount, @DurationMs,
                @CalculatedAt, @RunNumber, @ReplayId)
            ON CONFLICT (batch_id, label) DO NOTHING
            """, new
            {
                BatchId = batchId, run.Label, run.AssetId, run.ScriptVersion, DefinitionId = run.Definition?.Id, run.Status,
                run.Reason, run.Error, run.InputCount, run.UnchangedCount, run.ModifiedCount, run.FlaggedCount,
                run.RejectedCount, run.OutputCount, run.DurationMs, run.CalculatedAt, RunNumber = (replaced ?? 0) + 1,
                ReplayId = replayId
            }, transaction: transaction, cancellationToken: cancellationToken)) == 1;
    }

    // Returns the number of the run that was moved, or null when there is no failed run. It had stored neither output
    // nor dispositions, so nothing else refers to it (ADR-0028, ADR-0030).
    private static Task<int?> MoveFailedRunAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid batchId,
        string label, CancellationToken cancellationToken) => connection.ExecuteScalarAsync<int?>(new CommandDefinition("""
            WITH replaced AS (
                DELETE FROM transformation_run WHERE batch_id = @BatchId AND label = @Label AND status = 'failed' RETURNING *)
            INSERT INTO transformation_run_history (batch_id, label, run_number, script_version, definition_id, reason, error,
                input_count, duration_ms, calculated_at, processed_at, replay_id)
            SELECT batch_id, label, run_number, script_version, definition_id, reason, error,
                input_count, duration_ms, calculated_at, processed_at, replay_id FROM replaced
            RETURNING run_number
            """, new { BatchId = batchId, Label = label }, transaction, cancellationToken: cancellationToken));

    // Another process may store the same definition at the same moment; the second one waits and then does nothing.
    private static Task<int> RecordDefinitionAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        TransformationDefinition definition, CancellationToken cancellationToken) => connection.ExecuteAsync(new CommandDefinition("""
            INSERT INTO transformation_script (script_version, source) VALUES (@ScriptVersion, @Source) ON CONFLICT DO NOTHING;
            INSERT INTO transformation_definition (definition_id, document) VALUES (@Id, @Document::json) ON CONFLICT DO NOTHING;
            """, definition, transaction, cancellationToken: cancellationToken));

    // Evidence can be left from a run that was deleted by hand. This run took its place, so its evidence does as well.
    private static async Task RecordEvidenceAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid batchId,
        string label, RunEvidence evidence, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO transformation_evidence (last_sample_at, batch_id, label, input, output)
            VALUES (@time, @batch, @label, @input, @output)
            ON CONFLICT (batch_id, label, last_sample_at) DO UPDATE SET input = excluded.input, output = excluded.output
            """, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter("time", NpgsqlDbType.TimestampTz) { Value = evidence.LastSampleAt.ToUniversalTime() });
        command.Parameters.Add(new NpgsqlParameter<Guid>("batch", batchId));
        command.Parameters.Add(new NpgsqlParameter<string>("label", label));
        command.Parameters.Add(new NpgsqlParameter<byte[]>("input", evidence.Input) { NpgsqlDbType = NpgsqlDbType.Json });
        command.Parameters.Add(new NpgsqlParameter<byte[]>("output", evidence.Output) { NpgsqlDbType = NpgsqlDbType.Json });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task RecordDispositionsAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        Guid batchId, TransformationRecord run, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO sample_disposition (batch_id, label, sample_index, tag_id, time, disposition, reason)
            SELECT @batch, @label, item.* FROM unnest(@indexes, @tags, @times, @kinds, @reasons) AS item
            ON CONFLICT DO NOTHING
            """, connection, transaction);
        var items = run.Dispositions;
        command.Parameters.Add(new NpgsqlParameter<Guid>("batch", batchId));
        command.Parameters.Add(new NpgsqlParameter<string>("label", run.Label));
        command.Parameters.Add(new NpgsqlParameter<int[]>("indexes", items.Select(item => item.Index).ToArray()));
        command.Parameters.Add(new NpgsqlParameter<int[]>("tags", items.Select(item => item.TagId).ToArray()));
        command.Parameters.Add(new NpgsqlParameter<DateTime[]>("times", items.Select(item => item.SourceTimestamp.UtcDateTime).ToArray())
            { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter<string[]>("kinds", items.Select(item => item.Disposition).ToArray()));
        command.Parameters.Add(new NpgsqlParameter<string[]>("reasons", items.Select(item => item.Reason).ToArray()));
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
