namespace Telemetrix.Transformer.DeadLetters;

// What Kafka told the command about a replay. Failed means that it was certainly not written; Unknown means that no
// answer came, so the replay may exist and may still be processed.
public static class ReplayPublications
{
    public const string Pending = "pending";
    public const string Acknowledged = "acknowledged";
    public const string Failed = "failed";
    public const string Unknown = "unknown";
}

// The answer to one publication; the offset is missing when Kafka recognised a repeated send.
public sealed record ReplayPublication(string State, int? Partition, long? Offset, string? Error);

// What the Transformer did with a replay. No outcome means: not confirmed.
public static class ReplayOutcomes
{
    public const string Stored = "stored";
    public const string PartlyStored = "partly-stored";
    public const string Rejected = "rejected";
}

public sealed record ReplayRequest(long DlqOffset, DateTimeOffset RejectedAt, string Reason, string Scope, string AssetId,
    Guid BatchId, int SampleCount, DateTimeOffset FirstSampleAt, DateTimeOffset LastSampleAt, string Operator, string? Note,
    string Destination);

// One row of dead_letter_replay (ADR-0027).
public sealed record ReplayAttempt(Guid ReplayId, int Number, ReplayRequest Request, DateTimeOffset RequestedAt,
    string Publication, int? PublishedPartition, long? PublishedOffset, DateTimeOffset? PublishedAt, string? PublicationError,
    string? Outcome, DateTimeOffset? ProcessedAt, int? StoredCount, int? DuplicateCount, int? RejectedCount, string? Detail);

// The outcome of a processed replay, committed with the Measurements it describes.
public sealed record ReplayReceipt(Guid ReplayId, string Outcome, int RejectedCount, string? Detail, int Partition, long Offset);

// Whether another replay of a dead letter may start.
public static class ReplayRules
{
    // The publisher gives up after 10 seconds, so a publication still pending after this was interrupted.
    public static readonly TimeSpan PublicationDeadline = TimeSpan.FromMinutes(1);

    // Migration 001 drops raw Measurements after 30 days.
    public static readonly TimeSpan RawRetention = TimeSpan.FromDays(30);

    // `standing` is the attempt that stored the dead letter, or else its latest one. Null means: allowed.
    public static string? Refusal(ReplayAttempt? standing, DateTimeOffset now, bool force) => standing switch
    {
        _ when force => null,
        { Outcome: ReplayOutcomes.Stored } => $"attempt {standing.Number} already stored it",
        null or { Outcome: not null } or { Publication: ReplayPublications.Failed or ReplayPublications.Unknown } => null,
        { Publication: ReplayPublications.Pending } => now - standing.RequestedAt >= PublicationDeadline ? null
            : $"attempt {standing.Number} is being published",
        _ => $"attempt {standing.Number} is waiting for the Transformer"
    };
}
