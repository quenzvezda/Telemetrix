using System.Globalization;
using System.Text;
using Telemetrix.Transformer.Consuming;

namespace Telemetrix.Transformer.DeadLetters;

public sealed record SourcePosition(string Topic, int Partition, long Offset);

// A message of plant.telemetry.dlq as Kafka returned it. Offset and time together identify it (ADR-0027).
public sealed class DeadLetter(long offset, DateTimeOffset rejectedAt, byte[]? key, byte[]? payload,
    IReadOnlyList<KeyValuePair<string, byte[]?>> headers)
{
    private BatchSummary? summary;

    public long Offset => offset;
    public DateTimeOffset RejectedAt => rejectedAt;
    // Kept as bytes, because a replay must not change even a key that is not valid text.
    public byte[]? KeyBytes => key;
    public string? Key { get; } = key is null ? null : Encoding.UTF8.GetString(key);
    public byte[]? Payload => payload;
    public IReadOnlyList<KeyValuePair<string, byte[]?>> Headers => headers;

    public string Reason => Text(DeadLetterHeaders.Reason) ?? "unknown";
    public string? Error => Text(DeadLetterHeaders.Error);
    public string Scope => DeadLetterScopes.From(Text(DeadLetterHeaders.Scope), Text(DeadLetterHeaders.Reason));
    public BatchSummary Batch => summary ??= BatchSummary.Read(payload);
    // By contract the key is the Asset id, so it still names the Asset of an unreadable payload.
    public string? AssetId => Batch.AssetId ?? Key;

    // Samples in the original Batch; null when it was not recorded.
    public int? BatchSampleCount => Scope == DeadLetterScopes.Batch ? Batch.SampleCount
        : int.TryParse(Text(DeadLetterHeaders.BatchSamples), NumberStyles.None, CultureInfo.InvariantCulture, out var count) ? count : null;

    public SourcePosition? Source => Text(DeadLetterHeaders.SourceTopic) is { } topic
        && int.TryParse(Text(DeadLetterHeaders.SourcePartition), NumberStyles.None, CultureInfo.InvariantCulture, out var partition)
        && long.TryParse(Text(DeadLetterHeaders.SourceOffset), NumberStyles.None, CultureInfo.InvariantCulture, out var position)
            ? new SourcePosition(topic, partition, position) : null;

    private string? Text(string name) => headers.LastOrDefault(header => header.Key == name).Value is { } value
        ? Encoding.UTF8.GetString(value) : null;
}
