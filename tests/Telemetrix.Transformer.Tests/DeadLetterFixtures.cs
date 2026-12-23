using System.Text;
using Telemetrix.Contracts;
using Telemetrix.Transformer.DeadLetters;

namespace Telemetrix.Transformer.Tests;

internal static class DeadLetterFixtures
{
    public static readonly DateTimeOffset T0 = new(2026, 12, 23, 5, 0, 0, TimeSpan.Zero);

    public static TelemetryBatch Batch(string asset = "Pump01", string? label = null, params string[] tags) =>
        new(TelemetryBatch.SchemaVersionFor(label), Guid.NewGuid(), "opcua", "opc.tcp://test:50000", "Plant01", "Line01", asset, T0,
            (tags.Length == 0 ? ["Torque"] : tags).Select((tag, index) =>
                new BatchSample(tag, 40 + index, T0.AddSeconds(index), T0.AddSeconds(index), 0)).ToArray(), label);

    // One dead letter per second from T0 on.
    public static DeadLetter Rejected(long offset, TelemetryBatch? batch = null, string reason = "unknown-tag", string? scope = "samples",
        int? total = 7) => Raw(offset, "Pump01", TelemetryJson.Serialize(batch ?? Batch()), [("dlq.reason", reason),
            ("dlq.error", "Unknown Tags: Torque"), ("dlq.source.topic", "plant.telemetry.raw"), ("dlq.source.partition", "4"),
            ("dlq.source.offset", "1234"), ("dlq.scope", scope), ("dlq.batch.samples", total?.ToString())]);

    public static DeadLetter Raw(long offset, string? key, byte[]? payload, params (string Name, string? Value)[] headers) =>
        new(offset, T0.AddSeconds(offset), key is null ? null : Encoding.UTF8.GetBytes(key), payload, headers.Where(header => header.Value is not null)
            .Select(header => KeyValuePair.Create(header.Name, (byte[]?)Encoding.UTF8.GetBytes(header.Value!))).ToArray());
}

internal sealed class InMemoryDeadLetterLog(IEnumerable<DeadLetter> deadLetters, long start = 0) : IDeadLetterLog
{
    private readonly DeadLetter[] all = deadLetters.ToArray();
    public List<(long Start, long End)> Reads { get; } = [];

    public OffsetRange Retained() => new(start, all.Length == 0 ? start : all[^1].Offset + 1);
    public long OffsetAt(DateTimeOffset time) =>
        all.FirstOrDefault(item => item.RejectedAt.ToUnixTimeMilliseconds() >= time.ToUnixTimeMilliseconds())?.Offset ?? Retained().End;
    public IReadOnlyList<DeadLetter> Read(long from, long to, CancellationToken cancellationToken)
    {
        Reads.Add((from, to));
        return all.Where(item => item.Offset >= from && item.Offset < to).ToArray();
    }
}
