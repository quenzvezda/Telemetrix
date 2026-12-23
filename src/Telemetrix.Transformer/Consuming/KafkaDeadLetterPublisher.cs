using System.Text;
using System.Globalization;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Consuming;

public sealed class KafkaDeadLetterPublisher : IDeadLetterPublisher, IInvalidBatchPublisher, IDisposable
{
    private readonly IProducer<string, byte[]> producer;
    private readonly TimeProvider timeProvider;
    private readonly TransformerMetrics? metrics;

    public KafkaDeadLetterPublisher(IOptions<KafkaOptions> options, TimeProvider timeProvider, TransformerMetrics? metrics = null)
    {
        this.timeProvider = timeProvider;
        this.metrics = metrics;
        producer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = options.Value.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            AllowAutoCreateTopics = false,
            MessageTimeoutMs = 10000
        }).Build();
    }

    public Task PublishAsync(ConsumeResult<string, byte[]> result, string reason, string error,
        CancellationToken cancellationToken) =>
        ProduceAsync(CreateInvalidMessage(result, reason, error, timeProvider.GetUtcNow()), reason, cancellationToken);

    public Task PublishUnknownTagsAsync(RawBatchDelivery delivery, TelemetryBatch unknown, CancellationToken cancellationToken) =>
        ProduceAsync(CreateUnknownTagsMessage(delivery, unknown, timeProvider.GetUtcNow()), DeadLetterReasons.UnknownTag, cancellationToken);

    public Task PublishFailedTransformationAsync(RawBatchDelivery delivery, TelemetryBatch inputs, TransformationFailure failure,
        CancellationToken cancellationToken) =>
        ProduceAsync(CreateFailedTransformationMessage(delivery, inputs, failure, timeProvider.GetUtcNow()),
            DeadLetterReasons.TransformationFailed, cancellationToken);

    public static Message<string, byte[]> CreateInvalidMessage(ConsumeResult<string, byte[]> result,
        string reason, string error, DateTimeOffset timestamp) => Create(result.Message.Key, result.Message.Value,
            reason, error, DeadLetterScopes.Batch, result.TopicPartitionOffset, timestamp);

    public static Message<string, byte[]> CreateUnknownTagsMessage(RawBatchDelivery delivery, TelemetryBatch unknown,
        DateTimeOffset timestamp) => CreatePart(delivery, unknown, DeadLetterReasons.UnknownTag,
            $"Unknown Tags: {string.Join(", ", unknown.Samples.Select(sample => sample.Tag).Distinct(StringComparer.Ordinal))}",
            DeadLetterScopes.Samples, timestamp);

    public static Message<string, byte[]> CreateFailedTransformationMessage(RawBatchDelivery delivery, TelemetryBatch inputs,
        TransformationFailure failure, DateTimeOffset timestamp)
    {
        var message = CreatePart(delivery, inputs, DeadLetterReasons.TransformationFailed,
            $"{failure.Label}: {failure.Reason}: {failure.Error}", DeadLetterScopes.Transformation, timestamp);
        if (failure.ScriptVersion is { } version) Add(message.Headers, DeadLetterHeaders.ScriptVersion, version);
        return message;
    }

    public void Dispose() => producer.Dispose();

    private async Task ProduceAsync(Message<string, byte[]> message, string reason, CancellationToken cancellationToken)
    {
        await producer.ProduceAsync(KafkaOptions.DeadLetterTopic, message, cancellationToken);
        metrics?.DeadLetterAcknowledged(reason);
    }

    private static Message<string, byte[]> CreatePart(RawBatchDelivery delivery, TelemetryBatch part, string reason,
        string error, string scope, DateTimeOffset timestamp)
    {
        var message = Create(delivery.Key, TelemetryJson.Serialize(part), reason, error, scope,
            new TopicPartitionOffset(KafkaOptions.RawTopic, delivery.Partition, delivery.Offset), timestamp);
        Add(message.Headers, DeadLetterHeaders.BatchSamples, delivery.Batch.Samples.Count.ToString(CultureInfo.InvariantCulture));
        return message;
    }

    private static Message<string, byte[]> Create(string key, byte[] payload, string reason, string error, string scope,
        TopicPartitionOffset source, DateTimeOffset timestamp)
    {
        var headers = new Headers();
        Add(headers, DeadLetterHeaders.Reason, reason);
        headers.Add(DeadLetterHeaders.Error, Bounded(error));
        Add(headers, DeadLetterHeaders.SourceTopic, source.Topic);
        Add(headers, DeadLetterHeaders.SourcePartition, source.Partition.Value.ToString(CultureInfo.InvariantCulture));
        Add(headers, DeadLetterHeaders.SourceOffset, source.Offset.Value.ToString(CultureInfo.InvariantCulture));
        Add(headers, DeadLetterHeaders.Timestamp, timestamp.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        Add(headers, DeadLetterHeaders.Scope, scope);
        return new Message<string, byte[]> { Key = key, Value = payload, Headers = headers };
    }

    private static void Add(Headers headers, string name, string value) => headers.Add(name, Encoding.UTF8.GetBytes(value));

    // At most one kilobyte, cut between characters.
    private static byte[] Bounded(string error)
    {
        var bytes = Encoding.UTF8.GetBytes(error);
        if (bytes.Length <= 1024) return bytes;
        var length = 1024;
        while ((bytes[length] & 0xC0) == 0x80) length--;
        return bytes[..length];
    }
}
