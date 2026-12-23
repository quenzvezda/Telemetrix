using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Storage;

public interface IMeasurementWriter
{
    Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, CancellationToken cancellationToken);

    // Stores the transformation record with the Batch's Measurements in one transaction (ADR-0018).
    Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
        CancellationToken cancellationToken) => transformation is null
        ? WriteAsync(batchId, samples, cancellationToken)
        : throw new NotSupportedException("This writer cannot store transformation records.");

    // For an operator's replay: the run may replace a failed one (ADR-0028), and the attempt's outcome commits
    // together with the Measurements (ADR-0027). The receipt is null when the replay has no known attempt. Returns false,
    // and stores nothing, when an earlier delivery of the replay has been processed.
    Task<bool> WriteReplayAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
        ReplayReceipt? receipt, CancellationToken cancellationToken) =>
        throw new NotSupportedException("This writer cannot store replays.");
}
