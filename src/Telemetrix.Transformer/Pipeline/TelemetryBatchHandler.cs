using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;
using Polly;

namespace Telemetrix.Transformer.Pipeline;

public sealed class TelemetryBatchHandler(TagResolver resolver, IMeasurementWriter writer,
    IDeadLetterPublisher deadLetterPublisher, ILogger<TelemetryBatchHandler> logger,
    ResiliencePipeline storageRetry, TransformationStage? transformations = null, TransformerMetrics? metrics = null)
    : IRawBatchHandler
{
    public async Task HandleAsync(RawBatchDelivery delivery, CancellationToken cancellationToken)
    {
        var batch = delivery.Batch;
        using var scope = logger.BeginScope(new Dictionary<string, object?>
            { ["batchId"] = batch.BatchId, ["assetId"] = batch.AssetId });
        var resolution = await resolver.ResolveAsync(batch, cancellationToken);
        var validated = resolution.KnownSamples.Validate();
        // Raw Measurements are final before any script runs; a script only adds a record (ADR-0018).
        var transformation = transformations is null ? TransformationResult.None
            : await transformations.RunAsync(batch, resolution.KnownSamples, validated, replaceFailedRun: false, cancellationToken);

        var inserted = await storageRetry.ExecuteAsync(async ct =>
        {
            try { return await writer.WriteAsync(batch.BatchId, validated, transformation.Record, ct); }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                ct.ThrowIfCancellationRequested();
                logger.LogError(exception, "Storage failed for batch {BatchId}; retaining the raw offset for retry", batch.BatchId);
                throw;
            }
        }, cancellationToken);
        if (transformation.Record is { } run)
        {
            metrics?.TransformationCompleted(run);
            logger.LogTransformation(batch.BatchId, run);
        }
        // Unknown Tags have a dead letter of their own; without a known Sample there is nothing to transform again.
        if (transformation.Failure is { } failure && resolution.KnownSamples.Count > 0)
            await deadLetterPublisher.PublishFailedTransformationAsync(delivery,
                batch.WithSamples(resolution.KnownSamples.Select(known => known.Sample).ToArray()), failure, cancellationToken);
        if (resolution.DeadLetterBatch is { } unknown)
            await deadLetterPublisher.PublishUnknownTagsAsync(delivery, unknown, cancellationToken);

        logger.LogInformation("Processed batch {BatchId} for {AssetId}: known={KnownCount}, inserted={InsertedCount}, unknown={UnknownCount}",
            batch.BatchId, batch.AssetId, validated.Length, inserted, resolution.DeadLetterBatch?.Samples.Count ?? 0);
    }
}
