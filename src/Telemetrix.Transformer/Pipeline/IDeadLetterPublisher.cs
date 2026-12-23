using Telemetrix.Contracts;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Pipeline;

public interface IDeadLetterPublisher
{
    Task PublishUnknownTagsAsync(RawBatchDelivery delivery, TelemetryBatch unknown, CancellationToken cancellationToken);

    // `inputs` holds the Samples the script was given; their raw Measurements are already stored (ADR-0028).
    Task PublishFailedTransformationAsync(RawBatchDelivery delivery, TelemetryBatch inputs, TransformationFailure failure,
        CancellationToken cancellationToken);
}
