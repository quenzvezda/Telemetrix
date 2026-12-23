using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Tests;

public class DeadLetterMessageTests
{
    private static readonly DateTimeOffset Timestamp = new(2026, 12, 23, 5, 0, 0, TimeSpan.Zero);
    private static readonly TelemetryBatch Batch = new(2, Guid.NewGuid(), "opcua", "opc.tcp://test:50000", "Plant01", "Line01",
        "Pump01", Timestamp, [new("FlowRate", 50, Timestamp, Timestamp, 0), new("Torque", 1, Timestamp, Timestamp, 0),
            new("Torque", 2, Timestamp.AddSeconds(1), Timestamp, 0), new("Humidity", 3, Timestamp, Timestamp, 0)], "pump-cleaning");
    private static readonly RawBatchDelivery Delivery = new(Batch, "original-key", 4, 1234);

    [Fact]
    public void RejectedSamplesKeepTheBatchIdentityAndSayWhereTheyCameFrom()
    {
        var unknown = new TelemetryBatch(2, Batch.BatchId, Batch.Source, Batch.Endpoint, Batch.PlantId, Batch.LineId, Batch.AssetId,
            Batch.CreatedAt, [.. Batch.Samples.Skip(1)], Batch.Transformation);

        var message = KafkaDeadLetterPublisher.CreateUnknownTagsMessage(Delivery, unknown, Timestamp.ToOffset(TimeSpan.FromHours(7)));

        Assert.Equal("original-key", message.Key);
        Assert.Equal(Batch.BatchId, TelemetryJson.DeserializeValidated(message.Value).BatchId);
        Assert.Equal(new Dictionary<string, string>
        {
            ["dlq.reason"] = "unknown-tag", ["dlq.error"] = "Unknown Tags: Torque, Humidity",
            ["dlq.source.topic"] = "plant.telemetry.raw", ["dlq.source.partition"] = "4", ["dlq.source.offset"] = "1234",
            ["dlq.timestamp"] = Timestamp.ToString("O", CultureInfo.InvariantCulture),
            ["dlq.scope"] = "samples", ["dlq.batch.samples"] = "4"
        }, Headers(message));
    }

    [Theory]
    [InlineData("sha256:abc")]
    [InlineData(null)]
    public void FailedTransformationNamesLabelFailureAndVersion(string? version)
    {
        var message = KafkaDeadLetterPublisher.CreateFailedTransformationMessage(Delivery, Batch,
            new TransformationFailure("pump-cleaning", version, "script-error", "ZeroDivisionError"), Timestamp);

        var headers = Headers(message);
        Assert.Equal(("transformation-failed", "transformation", "pump-cleaning: script-error: ZeroDivisionError"),
            (headers["dlq.reason"], headers["dlq.scope"], headers["dlq.error"]));
        Assert.Equal(version, headers.GetValueOrDefault("dlq.script.version"));
        Assert.Equal(Batch.Samples, TelemetryJson.DeserializeValidated(message.Value).Samples);
    }

    [Fact]
    public void InvalidBatchCoversTheWholeBatch()
    {
        var message = KafkaDeadLetterPublisher.CreateInvalidMessage(new ConsumeResult<string, byte[]>
        {
            Topic = KafkaOptions.RawTopic, Partition = 2, Offset = 42, Message = new() { Key = "Pump01", Value = "{broken"u8.ToArray() }
        }, "invalid-json", "broken", Timestamp);

        var headers = Headers(message);
        Assert.Equal("batch", headers["dlq.scope"]);
        Assert.False(headers.ContainsKey("dlq.batch.samples"));
    }

    [Theory]
    [InlineData("samples", "anything", "samples")]
    [InlineData(null, "unknown-tag", "samples")]
    [InlineData(null, "invalid-json", "batch")]
    [InlineData(null, null, "batch")]
    public void ScopeOfOlderDeadLettersFollowsFromTheReason(string? scope, string? reason, string expected) =>
        Assert.Equal(expected, DeadLetterScopes.From(scope, reason));

    private static Dictionary<string, string> Headers(Message<string, byte[]> message) =>
        message.Headers.ToDictionary(header => header.Key, header => Encoding.UTF8.GetString(header.GetValueBytes()));
}
