using System.Text;
using Telemetrix.Contracts;
using Telemetrix.Transformer.DeadLetters;
using static Telemetrix.Transformer.Tests.DeadLetterFixtures;

namespace Telemetrix.Transformer.Tests;

public class DeadLetterModelTests
{
    [Fact]
    public void RejectedSamplesAreReadWithTheirBatchAndSource()
    {
        var batch = Batch("Tank01", "celsius-to-fahrenheit", "Torque", "Humidity", "Torque");

        var deadLetter = Rejected(42, batch);

        Assert.Equal(("unknown-tag", "samples", "Tank01", 7), (deadLetter.Reason, deadLetter.Scope, deadLetter.AssetId, deadLetter.BatchSampleCount));
        Assert.Equal(new SourcePosition("plant.telemetry.raw", 4, 1234), deadLetter.Source);
        Assert.Equal((2, batch.BatchId, "celsius-to-fahrenheit", 3),
            (deadLetter.Batch.SchemaVersion, deadLetter.Batch.BatchId, deadLetter.Batch.Transformation, deadLetter.Batch.SampleCount));
        Assert.Equal(["Torque", "Humidity"], deadLetter.Batch.Tags);
        Assert.Equal((T0, T0.AddSeconds(2)), (deadLetter.Batch.FirstSampleAt, deadLetter.Batch.LastSampleAt));
    }

    [Fact]
    public void DeadLetterFromAnEarlierVersionHasNoTotalAndNoSource()
    {
        var deadLetter = Raw(1, "Pump01", TelemetryJson.Serialize(Batch()), ("dlq.reason", "unknown-tag"));

        Assert.Equal("samples", deadLetter.Scope);
        Assert.Null(deadLetter.BatchSampleCount);
        Assert.Null(deadLetter.Source);
        Assert.Null(deadLetter.Error);
    }

    [Fact]
    public void UnsupportedBatchStillShowsItsIdentity()
    {
        var id = Guid.NewGuid();
        var payload = Encoding.UTF8.GetBytes($$"""{"schemaVersion":9,"batchId":"{{id}}","assetId":"Tank01","samples":[{"tag":"Level"},{"tag":7},null]}""");

        var deadLetter = Raw(1, "other-key", payload, ("dlq.reason", "unsupported-schema-version"));

        Assert.Equal(("batch", "Tank01", 3), (deadLetter.Scope, deadLetter.AssetId, deadLetter.BatchSampleCount));
        Assert.Equal((9, id), (deadLetter.Batch.SchemaVersion, deadLetter.Batch.BatchId));
        Assert.Equal(["Level"], deadLetter.Batch.Tags);
        Assert.Null(deadLetter.Batch.FirstSampleAt);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("{broken")]
    [InlineData("null")]
    [InlineData("[1]")]
    [InlineData("{\"assetId\":7,\"batchId\":\"x\",\"schemaVersion\":\"1\",\"samples\":{}}")]
    [InlineData("{\"assetId\":\"\\ud800\"}")]
    public void UnreadablePayloadFallsBackToTheKeyAndNeverThrows(string? payload)
    {
        var deadLetter = Raw(1, "Pump01", payload is null ? null : Encoding.UTF8.GetBytes(payload));

        Assert.Equal(("unknown", "batch", "Pump01"), (deadLetter.Reason, deadLetter.Scope, deadLetter.AssetId));
        Assert.Null(deadLetter.BatchSampleCount);
        Assert.Null(deadLetter.Batch.BatchId);
        Assert.Empty(deadLetter.Batch.Tags);
    }

    [Fact]
    public void BytesThatAreNotTextAreUnreadableToo()
    {
        var deadLetter = Raw(1, null, [0xFF, 0x00, 0x1B]);

        Assert.Null(deadLetter.AssetId);
        Assert.Null(deadLetter.Batch.SampleCount);
    }
}
