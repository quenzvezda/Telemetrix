using Telemetrix.Contracts;

namespace Telemetrix.Transformer.Pipeline;

internal static class BatchParts
{
    // The same Batch identity with only some of its Samples.
    public static TelemetryBatch WithSamples(this TelemetryBatch batch, IReadOnlyList<BatchSample> samples) =>
        new(batch.SchemaVersion, batch.BatchId, batch.Source, batch.Endpoint, batch.PlantId, batch.LineId,
            batch.AssetId, batch.CreatedAt, samples, batch.Transformation);

    // Quality from the status code, then the Tag's valid range (FR-22).
    public static ValidatedSample[] Validate(this IReadOnlyList<ResolvedSample> samples) => samples
        .Select(resolved => new ValidatedSample(resolved.Tag.TagId, resolved.Sample.SourceTimestamp, resolved.Sample.Value,
            RangeCheck.Evaluate(resolved.Sample.Value, QualityMapper.Map(resolved.Sample.StatusCode),
                resolved.Tag.MinValid, resolved.Tag.MaxValid))).ToArray();
}
