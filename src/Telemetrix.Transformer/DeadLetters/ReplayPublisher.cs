using Confluent.Kafka;
using Telemetrix.Transformer.Consuming;

namespace Telemetrix.Transformer.DeadLetters;

public interface IReplayPublisher
{
    Task<ReplayPublication> PublishAsync(DeadLetter deadLetter, Guid replayId, int attempt, CancellationToken cancellationToken);
}

public sealed class KafkaReplayPublisher(KafkaOptions options) : IReplayPublisher, IDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private readonly IProducer<byte[]?, byte[]?> producer = new ProducerBuilder<byte[]?, byte[]?>(new ProducerConfig
    {
        BootstrapServers = options.BootstrapServers,
        ClientId = "telemetrix-dead-letters",
        Acks = Acks.All,
        EnableIdempotence = true,
        AllowAutoCreateTopics = false,
        MessageTimeoutMs = (int)Timeout.TotalMilliseconds
    }).SetLogHandler((_, _) => { }).SetErrorHandler((_, _) => { }).Build();
    private bool topicExists;

    public async Task<ReplayPublication> PublishAsync(DeadLetter deadLetter, Guid replayId, int attempt, CancellationToken cancellationToken)
    {
        if (TopicProblem() is { } problem) return new(ReplayPublications.Failed, null, null, problem);

        // Not ProduceAsync: Confluent.Kafka 2.16 drops the persistence status on that path, and a send that timed out
        // after it was written would look as if it had certainly failed.
        var answer = new TaskCompletionSource<DeliveryReport<byte[]?, byte[]?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        try { producer.Produce(KafkaOptions.ReplayTopic, ReplayHeaders.Create(deadLetter, replayId, attempt), answer.SetResult); }
        catch (ProduceException<byte[]?, byte[]?> exception) { return new(ReplayPublications.Failed, null, null, exception.Error.Reason); }
        var report = await answer.Task.WaitAsync(cancellationToken);
        return report.Status switch
        {
            PersistenceStatus.Persisted => new(ReplayPublications.Acknowledged, report.Partition.Value,
                report.Offset.Value >= 0 ? report.Offset.Value : null, null),
            PersistenceStatus.NotPersisted => new(ReplayPublications.Failed, null, null, report.Error.Reason),
            _ => new(ReplayPublications.Unknown, null, null, $"{report.Error.Reason}; the replay may have been published nevertheless")
        };
    }

    public void Dispose() => producer.Dispose();

    // Asked first, because producing to a missing topic only ends in a timeout that does not say why.
    private string? TopicProblem()
    {
        if (topicExists) return null;
        try
        {
            using var admin = new DependentAdminClientBuilder(producer.Handle).Build();
            var topic = admin.GetMetadata(KafkaOptions.ReplayTopic, Timeout).Topics.Single();
            topicExists = topic.Error.Code != ErrorCode.UnknownTopicOrPart && topic.Partitions.Count > 0;
            return topicExists ? null
                : $"the topic {KafkaOptions.ReplayTopic} does not exist; start the Transformer with Replay:Enabled=true, which creates it";
        }
        catch (KafkaException exception) { return $"Kafka at {options.BootstrapServers} reported: {exception.Error.Reason}"; }
    }
}
