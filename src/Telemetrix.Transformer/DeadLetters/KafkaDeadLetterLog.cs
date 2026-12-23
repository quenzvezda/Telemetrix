using Confluent.Kafka;
using Telemetrix.Transformer.Consuming;

namespace Telemetrix.Transformer.DeadLetters;

// Reads plant.telemetry.dlq by assigning its partition. It never subscribes or commits, so no consumer group is
// created and no offset moves (ADR-0025).
public sealed class KafkaDeadLetterLog : IDeadLetterLog, IDisposable
{
    // The client requires a group id; without Subscribe or Commit the broker never learns about it.
    public const string GroupId = "telemetrix-dead-letters";
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static readonly TopicPartition Partition = new(KafkaOptions.DeadLetterTopic, new Partition(0));
    private readonly IConsumer<byte[]?, byte[]?> consumer;
    private readonly string bootstrapServers;

    public KafkaDeadLetterLog(KafkaOptions options)
    {
        bootstrapServers = options.BootstrapServers;
        consumer = new ConsumerBuilder<byte[]?, byte[]?>(new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = GroupId,
            ClientId = GroupId,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            EnablePartitionEof = true,
            AutoOffsetReset = AutoOffsetReset.Error,
            AllowAutoCreateTopics = false
        }).SetLogHandler((_, _) => { }).SetErrorHandler((_, _) => { }).Build();
    }

    public OffsetRange Retained() => Ask(() =>
    {
        using var admin = new DependentAdminClientBuilder(consumer.Handle).Build();
        var topic = admin.GetMetadata(KafkaOptions.DeadLetterTopic, Timeout).Topics.Single();
        if (topic.Error.Code == ErrorCode.UnknownTopicOrPart || topic.Partitions.Count == 0)
            throw new DeadLetterException($"The topic {KafkaOptions.DeadLetterTopic} does not exist yet. The Transformer creates it when it starts.");
        if (topic.Partitions.Count > 1)
            throw new DeadLetterException($"{KafkaOptions.DeadLetterTopic} has {topic.Partitions.Count} partitions; this command supports the one partition that the Transformer creates.");
        var offsets = consumer.QueryWatermarkOffsets(Partition, Timeout);
        return new OffsetRange(offsets.Low.Value, offsets.High.Value);
    });

    public long OffsetAt(DateTimeOffset time) => Ask(() =>
    {
        var found = consumer.OffsetsForTimes([new TopicPartitionTimestamp(Partition,
            new Timestamp(time.ToUnixTimeMilliseconds(), TimestampType.CreateTime))], Timeout).Single();
        return found.Offset.Value >= 0 ? found.Offset.Value : consumer.QueryWatermarkOffsets(Partition, Timeout).High.Value;
    });

    public IReadOnlyList<DeadLetter> Read(long start, long end, CancellationToken cancellationToken) => Ask(() =>
    {
        var result = new List<DeadLetter>();
        var position = start;
        consumer.Assign(new TopicPartitionOffset(Partition, position));
        try
        {
            while (true)
            {
                using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                deadline.CancelAfter(Timeout);
                ConsumeResult<byte[]?, byte[]?> next;
                try { next = consumer.Consume(deadline.Token); }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    throw new DeadLetterException($"Kafka returned no dead letter from offset {position} within {Timeout.TotalSeconds:0} seconds.");
                }
                catch (ConsumeException exception) when (exception.Error.Code == ErrorCode.Local_AutoOffsetReset)
                {
                    // Retention removed dead letters while they were being read; go on with what is left.
                    var oldest = consumer.QueryWatermarkOffsets(Partition, Timeout).Low.Value;
                    if (oldest <= position) throw;
                    if (oldest >= end) return result;
                    position = oldest;
                    consumer.Assign(new TopicPartitionOffset(Partition, position));
                    continue;
                }
                if (next.IsPartitionEOF || next.Offset.Value >= end) return result;
                result.Add(new DeadLetter(next.Offset.Value, new DateTimeOffset(next.Message.Timestamp.UtcDateTime),
                    next.Message.Key, next.Message.Value,
                    (next.Message.Headers ?? []).Select(header => KeyValuePair.Create(header.Key, header.GetValueBytes())).ToArray()!));
                if (next.Offset.Value == end - 1) return result;
                position = next.Offset.Value + 1;
            }
        }
        finally { consumer.Unassign(); }
    });

    public void Dispose()
    {
        consumer.Close();
        consumer.Dispose();
    }

    private T Ask<T>(Func<T> question)
    {
        try { return question(); }
        catch (KafkaException exception)
        {
            throw new DeadLetterException($"Kafka at {bootstrapServers} reported: {exception.Error.Reason}", exception);
        }
    }
}
