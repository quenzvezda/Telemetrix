using Telemetrix.Contracts;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Transformer.DeadLetters;

// Either an attempt with what Kafka answered, or the reason why there is none.
public sealed record ReplayRequestResult(DeadLetter DeadLetter, ReplayAttempt? Attempt, ReplayPublication? Publication, string? Refusal);

// Records an attempt, publishes the replay and notes what Kafka answered. It never claims that anything was stored.
public sealed class ReplayRequester(IReplayStore store, IReplayPublisher publisher, TimeProvider clock)
{
    // Such Measurements would be dropped again, and until then every refresh that reaches back to them erases rollups
    // whose raw Measurements are gone.
    public static bool IsBeyondRetention(DeadLetter deadLetter, DateTimeOffset now) =>
        deadLetter.Batch.FirstSampleAt < now - ReplayRules.RawRetention;

    // Null when this version of the Transformer accepts the payload as a Batch.
    public static string? InvalidReason(DeadLetter deadLetter)
    {
        try { TelemetryJson.DeserializeValidated(deadLetter.Payload); return null; }
        catch (TelemetryValidationException exception) { return $"it is still not a valid Batch ({exception.Reason}: {exception.Message})"; }
    }

    public async Task<ReplayRequestResult> RequestAsync(DeadLetter deadLetter, string operatorName, string? note, bool force,
        CancellationToken cancellationToken)
    {
        if (InvalidReason(deadLetter) is { } invalid) return new(deadLetter, null, null, invalid);
        if (!force && IsBeyondRetention(deadLetter, clock.GetUtcNow()))
            return new(deadLetter, null, null, $"its Samples are older than {ReplayRules.RawRetention.TotalDays:0} days, after which raw Measurements are dropped");
        var batch = TelemetryJson.DeserializeValidated(deadLetter.Payload);
        var (attempt, refusal) = await store.RequestAsync(new ReplayRequest(deadLetter.Offset, deadLetter.RejectedAt,
            deadLetter.Reason, deadLetter.Scope, batch.AssetId, batch.BatchId, batch.Samples.Count,
            batch.Samples.Min(sample => sample.SourceTimestamp), batch.Samples.Max(sample => sample.SourceTimestamp),
            operatorName, note, KafkaOptions.ReplayTopic), force, cancellationToken);
        if (attempt is null) return new(deadLetter, null, null, refusal);
        var publication = await publisher.PublishAsync(deadLetter, attempt.ReplayId, attempt.Number, cancellationToken);
        await store.PublishedAsync(attempt.ReplayId, publication, cancellationToken);
        return new(deadLetter, attempt, publication, null);
    }
}
