using Confluent.Kafka;
using Npgsql;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Transformer.DeadLetters;

// Processes one replay like a live Batch, with three differences: a rejection is recorded on the attempt and never
// dead-lettered again (ADR-0026), the outcome commits with the Measurements (ADR-0027), and the scope decides
// whether a transformation may run (ADR-0028). An exception means: keep the offset and try again.
public sealed class ReplayProcessor(TagResolver resolver, IMeasurementWriter writer, IReplayOutcomes outcomes,
    ILogger<ReplayProcessor> logger, TransformationStage? transformations = null, TransformerMetrics? metrics = null)
{
    public async Task ProcessAsync(ConsumeResult<string, byte[]> replay, CancellationToken cancellationToken)
    {
        var replayId = ReplayHeaders.ReplayId(replay.Message.Headers);
        using var replayScope = logger.BeginScope(new Dictionary<string, object?> { ["replayId"] = replayId });
        if (replayId is null)
            logger.LogWarning("Replay at offset {Offset} has no replay id; processing it without recording an attempt", replay.Offset.Value);
        // The cause may have been fixed since the first delivery. Storing now would contradict the recorded outcome.
        else if (await outcomes.IsCompletedAsync(replayId.Value, cancellationToken))
        {
            LogRepeated();
            return;
        }

        TelemetryBatch batch;
        try { batch = TelemetryJson.DeserializeValidated(replay.Message.Value); }
        catch (TelemetryValidationException exception)
        {
            await RejectAsync(new Judgement(ReplayOutcomes.Rejected, 0, $"{exception.Reason}: {exception.Message}"));
            return;
        }

        using var batchScope = logger.BeginScope(new Dictionary<string, object?>
            { ["batchId"] = batch.BatchId, ["assetId"] = batch.AssetId });
        try
        {
            var scope = ReplayHeaders.Scope(replay.Message.Headers);
            var resolution = await resolver.ResolveAsync(batch, cancellationToken);
            var validated = resolution.KnownSamples.Validate();
            // A script expects the whole Batch, so rejected Samples are never transformed on their own.
            var transformation = scope == DeadLetterScopes.Samples || transformations is null || validated.Length == 0
                ? TransformationResult.None
                : await transformations.RunAsync(batch, resolution.KnownSamples, validated, replaceFailedRun: true, cancellationToken);
            var judgement = Judge(batch, scope, validated.Length, resolution.DeadLetterBatch, transformation);
            if (validated.Length == 0)
            {
                await RejectAsync(judgement);
                return;
            }
            if (!await writer.WriteReplayAsync(batch.BatchId, validated, transformation.Record, Receipt(judgement), cancellationToken))
            {
                LogRepeated();
                return;
            }
            if (transformation.Record is { } run)
            {
                metrics?.TransformationCompleted(run);
                logger.LogTransformation(batch.BatchId, run);
            }
            Report(judgement);
        }
        catch (PostgresException exception) when (IsPermanent(exception))
        {
            logger.LogError(exception, "Replay of batch {BatchId} cannot be stored", batch.BatchId);
            await RejectAsync(new Judgement(ReplayOutcomes.Rejected, batch.Samples.Count, $"storage error {exception.SqlState}: {exception.MessageText}"));
        }

        async Task RejectAsync(Judgement judgement)
        {
            if (Receipt(judgement) is { } receipt) await outcomes.CompleteAsync(receipt, cancellationToken);
            Report(judgement);
        }

        ReplayReceipt? Receipt(Judgement judgement) => replayId is { } id ? new ReplayReceipt(id, judgement.Outcome,
            judgement.RejectedSamples, judgement.Detail, replay.Partition.Value, replay.Offset.Value) : null;

        void Report(Judgement judgement)
        {
            metrics?.ReplayProcessed(judgement.Outcome);
            logger.LogInformation("Processed replay {ReplayId}: outcome={Outcome}, rejected={RejectedCount}, detail={Detail}",
                replayId, judgement.Outcome, judgement.RejectedSamples, judgement.Detail);
        }

        void LogRepeated() => logger.LogInformation("Replay {ReplayId} was delivered again; its recorded outcome stays", replayId);
    }

    private sealed record Judgement(string Outcome, int RejectedSamples, string? Detail);

    private static Judgement Judge(TelemetryBatch batch, string scope, int known, TelemetryBatch? unknown, TransformationResult transformation)
    {
        var details = new List<string>();
        if (unknown is not null)
            details.Add($"unknown Tags: {string.Join(", ", unknown.Samples.Select(sample => sample.Tag).Distinct(StringComparer.Ordinal))}");
        if (transformation.Failure is { } failure)
            details.Add($"transformation failed: {failure.Reason}: {failure.Error}");
        else if (transformation.Skipped == TransformationStage.Disabled)
            details.Add("not transformed: scripting is disabled");
        else if (transformation.Skipped == TransformationStage.AlreadyRecorded)
            details.Add("the transformation had already succeeded");
        else if (scope == DeadLetterScopes.Samples && batch.Transformation is not null)
            details.Add("not transformed: a script needs the whole Batch");

        string outcome;
        if (scope == DeadLetterScopes.Transformation)
        {
            var succeeded = transformation is { Failure: null, Record: not null } or { Failure: null, Skipped: TransformationStage.AlreadyRecorded };
            outcome = succeeded ? ReplayOutcomes.Stored : ReplayOutcomes.Rejected;
        }
        else if (known == 0) outcome = ReplayOutcomes.Rejected;
        else outcome = unknown is null && transformation.Failure is null ? ReplayOutcomes.Stored : ReplayOutcomes.PartlyStored;
        return new Judgement(outcome, unknown?.Samples.Count ?? 0, details.Count == 0 ? null : string.Join("; ", details));
    }

    // Invalid data, a violated constraint, or a missing table or privilege: trying again would fail the same way.
    private static bool IsPermanent(PostgresException exception) => exception.SqlState[..2] is "22" or "23" or "42";
}
