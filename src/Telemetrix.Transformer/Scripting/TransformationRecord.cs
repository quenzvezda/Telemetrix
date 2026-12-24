using Telemetrix.Transformer.Pipeline;

namespace Telemetrix.Transformer.Scripting;

public sealed record SampleDisposition(int Index, int TagId, DateTimeOffset SourceTimestamp, string Disposition,
    string Reason);

// One durable transformation outcome per Batch and label, written with the Batch's Measurements (ADR-0018).
public sealed record TransformationRecord(string Label, string AssetId, string? ScriptVersion, string Status,
    string? Reason, string? Error, int InputCount, int UnchangedCount, int ModifiedCount, int FlaggedCount,
    int RejectedCount, IReadOnlyList<ValidatedSample> Derived, IReadOnlyList<SampleDisposition> Dispositions,
    double DurationMs)
{
    public const string Succeeded = "succeeded";
    public const string Failed = "failed";
    public const string UnknownLabel = "unknown-label";
    public const string OutputTagConflict = "output-tag-conflict";

    // Null for a label that is not registered.
    public TransformationDefinition? Definition { get; init; }
    // When the script was called. It is stored later, and much later when the database was down.
    public DateTimeOffset? CalculatedAt { get; init; }
    public RunEvidence? Evidence { get; init; }
    public int OutputCount => Derived.Count;
    public string Outcome => Reason ?? Succeeded;
    public TransformationFailure? Failure => Status == Failed ? new(Label, ScriptVersion, Reason ?? "", Error ?? "") : null;
}

public sealed record TransformationFailure(string Label, string? ScriptVersion, string Reason, string Error);

// What came of one Batch: a new record to store, the failure behind it or recorded earlier, or why nothing ran.
public sealed record TransformationResult(TransformationRecord? Record, TransformationFailure? Failure = null, string? Skipped = null)
{
    public static readonly TransformationResult None = new(Record: null);
}

internal static class TransformationLog
{
    public static void LogTransformation(this ILogger logger, Guid batchId, TransformationRecord run) =>
        logger.LogInformation("Transformation {Label} {ScriptVersion} for batch {BatchId}: outcome={Outcome}, inputs={InputCount}, unchanged={UnchangedCount}, modified={ModifiedCount}, flagged={FlaggedCount}, rejected={RejectedCount}, outputs={OutputCount}, durationMs={DurationMs}, definition={DefinitionId}, error={Error}",
            run.Label, run.ScriptVersion, batchId, run.Outcome, run.InputCount, run.UnchangedCount, run.ModifiedCount,
            run.FlaggedCount, run.RejectedCount, run.OutputCount, Math.Round(run.DurationMs, 3), run.Definition?.Id, run.Error);
}
