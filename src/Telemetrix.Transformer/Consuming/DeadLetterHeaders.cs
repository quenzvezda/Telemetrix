namespace Telemetrix.Transformer.Consuming;

// Headers of a message on plant.telemetry.dlq; every value is UTF-8 text.
public static class DeadLetterHeaders
{
    public const string Reason = "dlq.reason";
    public const string Error = "dlq.error";
    public const string SourceTopic = "dlq.source.topic";
    public const string SourcePartition = "dlq.source.partition";
    public const string SourceOffset = "dlq.source.offset";
    public const string Timestamp = "dlq.timestamp";
    public const string Scope = "dlq.scope";
    public const string BatchSamples = "dlq.batch.samples";
    public const string ScriptVersion = "dlq.script.version";
}

public static class DeadLetterReasons
{
    public const string UnknownTag = "unknown-tag";
    public const string TransformationFailed = "transformation-failed";
}

// What a dead letter covers: a whole Batch, some of its Samples, or only the output of its transformation.
public static class DeadLetterScopes
{
    public const string Batch = "batch";
    public const string Samples = "samples";
    public const string Transformation = "transformation";

    // Dead letters written before the scope header existed are told apart by their reason.
    public static string From(string? scope, string? reason) => scope
        ?? (reason == DeadLetterReasons.UnknownTag ? Samples : Batch);
}
